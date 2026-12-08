// Command paystress is the acceptance driver for the payment-plan
// migration. It concurrently schedules, reschedules, cancels and queries
// plans against the service while a migration driver walks the service
// through continuous dual-write, cutover and smooth config reloads. It
// then verifies, against the PostgreSQL ledger and audit trail, that:
//
//   - no legitimate request failed unexpectedly (zero 5xx / transport errors);
//   - a successfully cancelled plan was never charged;
//   - a successfully rescheduled plan was never charged at its old time;
//   - every valid plan version produced at most one deduction, and every
//     plan that stayed valid past its execution time produced exactly one;
//   - identical biz_no values under different merchants stayed isolated.
//
// Usage:
//
//	paystress run     -api URL -dsn DSN [-duration 60s] [-workers 16]
//	paystress load    (only generate load, write JSONL records)
//	paystress drive   (only run the migration sequence)
//	paystress verify  (only verify; needs -dsn and the records file)
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hibiken/asynq/paymentplan"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		cmdRun(os.Args[2:])
	case "load":
		cmdLoad(os.Args[2:])
	case "drive":
		cmdDrive(os.Args[2:])
	case "verify":
		cmdVerify(os.Args[2:])
	case "reset":
		cmdReset(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `usage: paystress <command> [flags]

commands:
  run      full acceptance: load + migration drive + settle + verify
  load     only generate load against the API
  drive    only run the migration phase sequence
  verify   only verify invariants from records and PostgreSQL
  reset    drop all tables and flush both Redis instances

run "paystress <command> -h" for command flags
`)
}

type commonFlags struct {
	api       string
	dsn       string
	duration  time.Duration
	workers   int
	merchants int
	bizNos    int
	records   string
	seed      int64
}

func bindCommon(fs *flag.FlagSet, c *commonFlags) {
	fs.StringVar(&c.api, "api", envOr("PAYSTRESS_API", "http://127.0.0.1:8080"), "base URL of the payment-plan API")
	fs.StringVar(&c.dsn, "dsn", envOr("PAYSTRESS_DSN", ""), "PostgreSQL DSN (required for run/verify)")
	fs.DurationVar(&c.duration, "duration", 60*time.Second, "load duration")
	fs.IntVar(&c.workers, "workers", 16, "concurrent load workers")
	fs.IntVar(&c.merchants, "merchants", 8, "number of distinct merchants")
	fs.IntVar(&c.bizNos, "biznos", 40, "number of business numbers shared across merchants")
	fs.StringVar(&c.records, "records", "paystress-records.jsonl", "path to the JSONL records file")
	fs.Int64Var(&c.seed, "seed", time.Now().UnixNano(), "random seed")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// ---- records ----

type record struct {
	TS           time.Time `json:"ts"`
	Op           string    `json:"op"` // schedule|reschedule|cancel|get|admin
	MerchantID   string    `json:"merchant_id,omitempty"`
	BizNo        string    `json:"biz_no,omitempty"`
	Status       int       `json:"status"` // HTTP status; 0 = transport error
	LatencyMs    int64     `json:"latency_ms"`
	Version      int64     `json:"version,omitempty"`
	OldVersion   int64     `json:"old_version,omitempty"`
	ExecuteAt    time.Time `json:"execute_at,omitempty"`
	OldExecuteAt time.Time `json:"old_execute_at,omitempty"`
	Detail       string    `json:"detail,omitempty"`
}

type recorder struct {
	mu sync.Mutex
	w  *bufio.Writer
	f  *os.File
}

func newRecorder(path string) (*recorder, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &recorder{w: bufio.NewWriter(f), f: f}, nil
}

func (r *recorder) add(rec record) {
	r.mu.Lock()
	defer r.mu.Unlock()
	data, _ := json.Marshal(rec)
	r.w.Write(data)
	r.w.WriteByte('\n')
}

func (r *recorder) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.w.Flush()
	r.f.Close()
}

func readRecords(path string) ([]record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []record
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec record
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, fmt.Errorf("bad record line: %w", err)
		}
		out = append(out, rec)
	}
	return out, sc.Err()
}

// ---- load generator ----

type loadGen struct {
	c      *commonFlags
	client *http.Client
	rec    *recorder
	ops    atomic.Int64
}

func newLoadGen(c *commonFlags, rec *recorder) *loadGen {
	return &loadGen{
		c:   c,
		rec: rec,
		client: &http.Client{
			Timeout: 15 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 256,
			},
		},
	}
}

func (g *loadGen) run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < g.c.workers; i++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			g.worker(ctx, rand.New(rand.NewSource(seed)))
		}(g.c.seed + int64(i)*7919)
	}
	wg.Wait()
}

func (g *loadGen) worker(ctx context.Context, rnd *rand.Rand) {
	for ctx.Err() == nil {
		merchant := fmt.Sprintf("m%02d", rnd.Intn(g.c.merchants))
		bizNo := fmt.Sprintf("B%03d", rnd.Intn(g.c.bizNos))
		// Weighted op choice: schedule 45%, reschedule 25%, cancel 20%, get 10%.
		var op string
		switch x := rnd.Intn(100); {
		case x < 45:
			op = "schedule"
		case x < 70:
			op = "reschedule"
		case x < 90:
			op = "cancel"
		default:
			op = "get"
		}
		g.doOp(ctx, rnd, op, merchant, bizNo)
		g.ops.Add(1)
		// Small jitter to avoid lock-step workers.
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(rnd.Intn(30)) * time.Millisecond):
		}
	}
}

func (g *loadGen) doOp(ctx context.Context, rnd *rand.Rand, op, merchant, bizNo string) {
	rec := record{TS: time.Now(), Op: op, MerchantID: merchant, BizNo: bizNo}
	start := time.Now()
	defer func() {
		rec.LatencyMs = time.Since(start).Milliseconds()
		g.rec.add(rec)
	}()

	// Each request gets its own context: the load context carries the
	// overall deadline, and requests started just before it fires must
	// still run to completion rather than fail artificially.
	reqCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var url, body string
	switch op {
	case "schedule":
		url = g.c.api + "/v1/plans"
		execAt := time.Now().Add(time.Duration(2+rnd.Intn(18)) * time.Second)
		rec.ExecuteAt = execAt
		body = fmt.Sprintf(`{"merchant_id":%q,"biz_no":%q,"amount_cents":%d,"execute_at":%q}`,
			merchant, bizNo, 100+rnd.Int63n(100000), execAt.UTC().Format(time.RFC3339Nano))
	case "reschedule":
		url = g.c.api + "/v1/plans/reschedule"
		execAt := time.Now().Add(time.Duration(2+rnd.Intn(18)) * time.Second)
		rec.ExecuteAt = execAt
		body = fmt.Sprintf(`{"merchant_id":%q,"biz_no":%q,"execute_at":%q}`,
			merchant, bizNo, execAt.UTC().Format(time.RFC3339Nano))
	case "cancel":
		url = g.c.api + "/v1/plans/cancel"
		body = fmt.Sprintf(`{"merchant_id":%q,"biz_no":%q}`, merchant, bizNo)
	case "get":
		g.doGet(reqCtx, &rec, merchant, bizNo)
		return
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		rec.Detail = err.Error()
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.client.Do(req)
	if err != nil {
		rec.Status = 0
		rec.Detail = err.Error()
		return
	}
	defer resp.Body.Close()
	rec.Status = resp.StatusCode
	var pr struct {
		Plan         *paymentplan.Plan `json:"plan"`
		OldVersion   *int64            `json:"old_version"`
		OldExecuteAt *time.Time        `json:"old_execute_at"`
		Error        string            `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&pr); err == nil {
		if pr.Plan != nil {
			rec.Version = pr.Plan.Version
			rec.ExecuteAt = pr.Plan.ExecuteAt
		}
		if pr.OldVersion != nil {
			rec.OldVersion = *pr.OldVersion
		}
		if pr.OldExecuteAt != nil {
			rec.OldExecuteAt = *pr.OldExecuteAt
		}
		rec.Detail = pr.Error
	}
}

func (g *loadGen) doGet(ctx context.Context, rec *record, merchant, bizNo string) {
	url := fmt.Sprintf("%s/v1/plans?merchant_id=%s&biz_no=%s", g.c.api, merchant, bizNo)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		rec.Detail = err.Error()
		return
	}
	resp, err := g.client.Do(req)
	if err != nil {
		rec.Status = 0
		rec.Detail = err.Error()
		return
	}
	defer resp.Body.Close()
	rec.Status = resp.StatusCode
	var pr struct {
		Plan  *paymentplan.Plan `json:"plan"`
		Error string            `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&pr); err == nil {
		if pr.Plan != nil {
			rec.Version = pr.Plan.Version
			rec.ExecuteAt = pr.Plan.ExecuteAt
		}
		rec.Detail = pr.Error
	}
}

// ---- migration driver ----

type driver struct {
	c      *commonFlags
	client *http.Client
	rec    *recorder
}

func (d *driver) post(path, body string) error {
	rec := record{TS: time.Now(), Op: "admin", Detail: path + " " + body}
	start := time.Now()
	defer func() {
		rec.LatencyMs = time.Since(start).Milliseconds()
		d.rec.add(rec)
	}()
	req, err := http.NewRequest(http.MethodPost, d.c.api+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.client.Do(req)
	if err != nil {
		rec.Status = 0
		return fmt.Errorf("POST %s: %w", path, err)
	}
	defer resp.Body.Close()
	rec.Status = resp.StatusCode
	if resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s -> %d", path, resp.StatusCode)
	}
	return nil
}

// run executes the migration timeline while the load is running:
// old_only -> dual_write (持续双写) -> cutover (切流) -> smooth reloads ->
// new_only.
func (d *driver) run(ctx context.Context) error {
	steps := []struct {
		wait  time.Duration
		desc  string
		phase string
	}{
		{3 * time.Second, "start continuous dual-write", "dual_write"},
		{20 * time.Second, "cut over primary to the new redis", "cutover"},
		{20 * time.Second, "retire the old redis", "new_only"},
	}
	for _, s := range steps {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.wait):
		}
		fmt.Printf("[drive] %s: phase -> %s\n", s.desc, s.phase)
		if err := d.post("/admin/migration/phase", fmt.Sprintf(`{"phase":%q}`, s.phase)); err != nil {
			return err
		}
		// Exercise the smooth config reload after every transition: the
		// service re-reads its (self-persisted) config without dropping
		// in-flight requests.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
		fmt.Printf("[drive] smooth config reload\n")
		if err := d.post("/admin/config/reload", `{}`); err != nil {
			return err
		}
	}
	return nil
}

// ---- commands ----

func cmdRun(args []string) {
	c := &commonFlags{}
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	bindCommon(fs, c)
	settle := fs.Duration("settle", 45*time.Second, "max wait for due deductions after load stops")
	fs.Parse(args)
	if c.dsn == "" {
		fmt.Fprintln(os.Stderr, "-dsn is required for run")
		os.Exit(2)
	}

	rec, err := newRecorder(c.records)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if !waitForAPI(c.api, 90*time.Second) {
		fmt.Println("[run] API did not become healthy in time")
		rec.close()
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	gen := newLoadGen(c, rec)
	drv := &driver{c: c, client: &http.Client{Timeout: 15 * time.Second}, rec: rec}

	fmt.Printf("[run] load for %s with %d workers (%d merchants x %d biz_nos)\n",
		c.duration, c.workers, c.merchants, c.bizNos)
	loadDone := make(chan struct{})
	go func() {
		loadCtx, stop := context.WithTimeout(ctx, c.duration)
		defer stop()
		gen.run(loadCtx)
		close(loadDone)
	}()

	driveErr := make(chan error, 1)
	go func() { driveErr <- drv.run(ctx) }()

	<-loadDone
	cancel()
	if err := <-driveErr; err != nil && err != context.Canceled {
		fmt.Printf("[run] MIGRATION DRIVER FAILED: %v\n", err)
		rec.close()
		os.Exit(1)
	}
	fmt.Printf("[run] load finished: %d ops; settling (up to %s)\n", gen.ops.Load(), *settle)

	if !waitSettled(c.dsn, *settle) {
		fmt.Println("[run] SYSTEM DID NOT SETTLE: due plans still uncharged")
		rec.close()
		os.Exit(1)
	}
	rec.close()

	if !verify(c, nil) {
		os.Exit(1)
	}
	fmt.Println("[run] ACCEPTANCE PASSED")
}

func cmdLoad(args []string) {
	c := &commonFlags{}
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	bindCommon(fs, c)
	fs.Parse(args)
	rec, err := newRecorder(c.records)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer rec.close()
	gen := newLoadGen(c, rec)
	ctx, stop := context.WithTimeout(context.Background(), c.duration)
	defer stop()
	gen.run(ctx)
	fmt.Printf("[load] finished: %d ops\n", gen.ops.Load())
}

func cmdDrive(args []string) {
	c := &commonFlags{}
	fs := flag.NewFlagSet("drive", flag.ExitOnError)
	bindCommon(fs, c)
	fs.Parse(args)
	rec, err := newRecorder(c.records)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer rec.close()
	drv := &driver{c: c, client: &http.Client{Timeout: 15 * time.Second}, rec: rec}
	if err := drv.run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func cmdVerify(args []string) {
	c := &commonFlags{}
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	bindCommon(fs, c)
	fs.Parse(args)
	if c.dsn == "" {
		fmt.Fprintln(os.Stderr, "-dsn is required for verify")
		os.Exit(2)
	}
	if !verify(c, nil) {
		os.Exit(1)
	}
	fmt.Println("[verify] ALL INVARIANTS HOLD")
}

// waitForAPI polls the service health endpoint until it answers or the
// timeout elapses.
func waitForAPI(api string, timeout time.Duration) bool {
	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.Get(api + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return true
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}

// waitSettled polls PostgreSQL until no due plan remains uncharged.
func waitSettled(dsn string, timeout time.Duration) bool {
	ctx := context.Background()
	store, err := paymentplan.NewStore(ctx, dsn)
	if err != nil {
		fmt.Println("[settle] store:", err)
		return false
	}
	defer store.Close()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		n, err := store.CountUnchargedDue(ctx, time.Now().Add(-2*time.Second))
		if err != nil {
			fmt.Println("[settle] count:", err)
			return false
		}
		if n == 0 {
			return true
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}
