package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/hibiken/asynq/paymentplan"
)

// verify checks every acceptance invariant. It returns true when all hold.
func verify(c *commonFlags, _ any) bool {
	ok := true
	fail := func(format string, args ...any) {
		ok = false
		fmt.Printf("[verify] FAIL: "+format+"\n", args...)
	}

	// ---- 1. request-level: zero unexpected failures of legal requests ----
	recs, err := readRecords(c.records)
	if err != nil {
		fmt.Println("[verify] cannot read records:", err)
		return false
	}
	var unexpected, total int
	for _, r := range recs {
		total++
		switch {
		case r.Status == 0:
			unexpected++
			fmt.Printf("[verify]   transport error: %+v\n", r)
		case r.Status >= 500:
			unexpected++
			fmt.Printf("[verify]   server error: %+v\n", r)
		case r.Status >= 400 && r.Status != 400 && r.Status != 404 && r.Status != 409:
			unexpected++
			fmt.Printf("[verify]   surprising status: %+v\n", r)
		}
	}
	fmt.Printf("[verify] %d requests recorded, %d unexpected failures\n", total, unexpected)
	if unexpected > 0 {
		fail("legal requests produced %d unexpected failures (want 0)", unexpected)
	}
	if total == 0 {
		fail("no requests were recorded")
	}

	// ---- 2. database-level invariants ----
	ctx := context.Background()
	store, err := paymentplan.NewStore(ctx, c.dsn)
	if err != nil {
		fmt.Println("[verify] store:", err)
		return false
	}
	defer store.Close()

	ledger, err := store.AllLedger(ctx)
	if err != nil {
		fmt.Println("[verify] ledger:", err)
		return false
	}
	plans, err := store.AllPlans(ctx)
	if err != nil {
		fmt.Println("[verify] plans:", err)
		return false
	}
	events, err := store.AllEvents(ctx)
	if err != nil {
		fmt.Println("[verify] events:", err)
		return false
	}

	type key struct {
		merchant, biz string
		version       int64
	}
	type planKey struct {
		merchant, biz string
	}

	ledgerCount := make(map[key]int)
	for _, e := range ledger {
		ledgerCount[key{e.MerchantID, e.BizNo, e.PlanVersion}]++
	}

	// Index events per plan version.
	type versionInfo struct {
		createdAt    time.Time // when this version was minted
		executeAt    time.Time // execution time of this version
		cancelled    bool
		cancelledAt  time.Time
		charged      bool
		chargedAt    time.Time
		superseded   bool // a reschedule minted the next version
		supersededAt time.Time
	}
	versions := make(map[key]*versionInfo)
	planVersions := make(map[planKey][]int64)
	for _, ev := range events {
		k := key{ev.MerchantID, ev.BizNo, ev.Version}
		vi := versions[k]
		if vi == nil {
			vi = &versionInfo{}
			versions[k] = vi
		}
		switch ev.Event {
		case paymentplan.EventScheduled, paymentplan.EventRescheduled:
			vi.createdAt = ev.At
			vi.executeAt = ev.ExecuteAt
			planVersions[planKey{ev.MerchantID, ev.BizNo}] = append(planVersions[planKey{ev.MerchantID, ev.BizNo}], ev.Version)
			if ev.Event == paymentplan.EventRescheduled {
				// The previous version was superseded at this moment.
				prev := key{ev.MerchantID, ev.BizNo, ev.Version - 1}
				pvi := versions[prev]
				if pvi == nil {
					pvi = &versionInfo{}
					versions[prev] = pvi
				}
				pvi.superseded = true
				pvi.supersededAt = ev.At
			}
		case paymentplan.EventCancelled:
			vi.cancelled = true
			vi.cancelledAt = ev.At
		case paymentplan.EventCharged:
			vi.charged = true
			vi.chargedAt = ev.At
		}
	}

	// 2a. exactly-once: no plan version was deducted more than once.
	for k, n := range ledgerCount {
		if n > 1 {
			fail("plan %s/%s v%d was deducted %d times", k.merchant, k.biz, k.version, n)
		}
	}

	// 2b. every ledger row corresponds to a charged event (no phantom charges).
	for _, e := range ledger {
		vi := versions[key{e.MerchantID, e.BizNo, e.PlanVersion}]
		if vi == nil || !vi.charged {
			fail("ledger entry %+v has no matching charge event", e)
		}
	}

	// 2c. a successfully cancelled plan version was never charged.
	for k, vi := range versions {
		if vi.cancelled && ledgerCount[k] > 0 {
			fail("plan %s/%s v%d was cancelled at %s but still deducted",
				k.merchant, k.biz, k.version, vi.cancelledAt)
		}
	}

	// 2d. a version superseded by a reschedule before its execution time
	// was never charged at the old time.
	for k, vi := range versions {
		if vi.superseded && vi.executeAt.After(vi.supersededAt) && ledgerCount[k] > 0 {
			fail("plan %s/%s v%d was rescheduled at %s (before old execute_at %s) but still deducted",
				k.merchant, k.biz, k.version, vi.supersededAt, vi.executeAt)
		}
	}

	// 2e. a version that stayed valid past its execution time was charged
	// exactly once (nothing dropped).
	now := time.Now()
	for k, vi := range versions {
		if k.version == 0 {
			continue // placeholder created by the supersede marker
		}
		if vi.cancelled || vi.superseded {
			continue
		}
		if vi.executeAt.Before(now.Add(-2*time.Second)) && !vi.charged {
			fail("plan %s/%s v%d stayed valid past execute_at %s but was never deducted",
				k.merchant, k.biz, k.version, vi.executeAt)
		}
		if vi.charged && ledgerCount[k] != 1 {
			fail("plan %s/%s v%d charged event exists but ledger count is %d",
				k.merchant, k.biz, k.version, ledgerCount[k])
		}
	}

	// 2f. final plan states are consistent with the ledger.
	for _, p := range plans {
		k := key{p.MerchantID, p.BizNo, p.Version}
		switch p.Status {
		case paymentplan.StatusCharged:
			if ledgerCount[k] != 1 {
				fail("plan %s/%s final v%d is charged but ledger count is %d",
					p.MerchantID, p.BizNo, p.Version, ledgerCount[k])
			}
		case paymentplan.StatusCancelled:
			if ledgerCount[k] != 0 {
				fail("plan %s/%s final v%d is cancelled but ledger count is %d",
					p.MerchantID, p.BizNo, p.Version, ledgerCount[k])
			}
		case paymentplan.StatusScheduled:
			if p.ExecuteAt.Before(now.Add(-2 * time.Second)) {
				fail("plan %s/%s final v%d is still scheduled although due at %s",
					p.MerchantID, p.BizNo, p.Version, p.ExecuteAt)
			}
		}
	}

	// 2g. tenant isolation: per (merchant, biz_no) the version sequence of
	// creation events must be contiguous from 1 — cross-merchant
	// interference would show up as gaps or foreign versions.
	for pk, vs := range planVersions {
		sort.Slice(vs, func(i, j int) bool { return vs[i] < vs[j] })
		for i, v := range vs {
			if v != int64(i+1) {
				fail("plan %s/%s has non-contiguous version sequence %v (cross-talk?)",
					pk.merchant, pk.biz, vs)
				break
			}
		}
	}

	// 2h. shared biz_no across merchants: confirm the load actually
	// exercised identical numbers under different merchants.
	bizMerchants := make(map[string]map[string]bool)
	for _, r := range recs {
		if r.BizNo == "" {
			continue
		}
		if bizMerchants[r.BizNo] == nil {
			bizMerchants[r.BizNo] = make(map[string]bool)
		}
		bizMerchants[r.BizNo][r.MerchantID] = true
	}
	shared := 0
	for _, ms := range bizMerchants {
		if len(ms) > 1 {
			shared++
		}
	}
	fmt.Printf("[verify] %d biz_nos were exercised under multiple merchants\n", shared)
	if shared == 0 {
		fail("tenant isolation was not exercised: no biz_no shared across merchants")
	}

	// ---- summary ----
	fmt.Printf("[verify] ledger rows: %d, plans: %d, events: %d\n", len(ledger), len(plans), len(events))
	if ok {
		fmt.Println("[verify] all invariants hold")
	}
	return ok
}

var _ = os.Stdout // keep os imported if unused in future edits
