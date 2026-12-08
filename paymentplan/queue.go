package paymentplan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
)

// TaskTypeDeduct is the asynq task type carrying a deduction candidate.
const TaskTypeDeduct = "payment:deduct"

// DeductPayload is the payload of a deduction candidate task.
type DeductPayload struct {
	MerchantID  string    `json:"merchant_id"`
	BizNo       string    `json:"biz_no"`
	Version     int64     `json:"version"`
	AmountCents int64     `json:"amount_cents"`
	ExecuteAt   time.Time `json:"execute_at"`
}

// DeductTaskID returns the deterministic asynq task ID of the deduction
// candidate for one plan version. Deterministic IDs make enqueues
// idempotent within one Redis and let the service retire superseded
// candidates by ID.
func DeductTaskID(merchantID, bizNo string, version int64) string {
	return fmt.Sprintf("deduct:%s:%s:%d", merchantID, bizNo, version)
}

// NewDeductTask builds the asynq task for a plan version.
func NewDeductTask(plan *Plan) (*asynq.Task, error) {
	payload, err := json.Marshal(DeductPayload{
		MerchantID:  plan.MerchantID,
		BizNo:       plan.BizNo,
		Version:     plan.Version,
		AmountCents: plan.AmountCents,
		ExecuteAt:   plan.ExecuteAt,
	})
	if err != nil {
		return nil, err
	}
	return asynq.NewTask(TaskTypeDeduct, payload), nil
}

// redisSide bundles the asynq client and inspector of one Redis backend.
type redisSide struct {
	name      Side
	key       string // endpoint fingerprint, to detect config changes
	client    *asynq.Client
	inspector *asynq.Inspector
}

// QueueHub fans mutations out to the Redis backends selected by the
// current migration phase. It is rebuilt only when Redis endpoints change;
// phase changes are applied per request from the config snapshot, so
// switching phases never interrupts in-flight traffic.
type QueueHub struct {
	mu    sync.RWMutex
	sides map[Side]*redisSide
}

// NewQueueHub connects to both Redis backends described by cfg.
func NewQueueHub(cfg *Config) (*QueueHub, error) {
	h := &QueueHub{sides: make(map[Side]*redisSide)}
	if err := h.Rebuild(cfg); err != nil {
		return nil, err
	}
	return h, nil
}

// Rebuild replaces connections whose endpoint configuration changed.
// Backends whose config is unchanged keep serving with their existing
// connections, so a smooth reload touching only the phase is a no-op here.
// The rebuild is atomic: if any changed endpoint is unreachable, the
// previous connection set keeps serving untouched.
func (h *QueueHub) Rebuild(cfg *Config) error {
	want := map[Side]RedisConfig{
		SideOld: cfg.Redis.Old,
		SideNew: cfg.Redis.New,
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	// Phase 1: build replacements for changed sides without touching the
	// live set.
	type pending struct {
		side *redisSide
		old  *redisSide
	}
	var pendings []pending
	for side, rc := range want {
		key := fmt.Sprintf("%s|%d|%s", rc.Addr, rc.DB, rc.Password)
		if cur, ok := h.sides[side]; ok && cur != nil && cur.key == key {
			continue
		}
		uc := redis.NewClient(&redis.Options{Addr: rc.Addr, Password: rc.Password, DB: rc.DB})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := uc.Ping(ctx).Err()
		cancel()
		if err != nil {
			uc.Close()
			for _, p := range pendings {
				p.side.client.Close()
				p.side.inspector.Close()
			}
			return fmt.Errorf("paymentplan: redis %s (%s) not reachable: %w", side, rc.Addr, err)
		}
		ns := &redisSide{
			name:      side,
			key:       key,
			client:    asynq.NewClientFromRedisClient(uc),
			inspector: asynq.NewInspectorFromRedisClient(uc),
		}
		pendings = append(pendings, pending{side: ns, old: h.sides[side]})
	}
	// Phase 2: swap in the new connections and release the old ones.
	for _, p := range pendings {
		h.sides[p.side.name] = p.side
		if p.old != nil {
			p.old.client.Close()
			p.old.inspector.Close()
		}
	}
	return nil
}

// Close releases all connections.
func (h *QueueHub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, s := range h.sides {
		s.client.Close()
		s.inspector.Close()
	}
	h.sides = make(map[Side]*redisSide)
}

// EnqueueResult reports the per-side outcome of one fan-out enqueue.
type EnqueueResult struct {
	Side  Side
	Error error
}

// EnqueueDeduct enqueues the deduction candidate of plan to every write
// target of phase. A task that already exists in a side (same
// deterministic ID) is treated as success on that side, making the
// operation idempotent. The per-side outcomes are returned; the caller
// decides whether the primary side succeeded.
func (h *QueueHub) EnqueueDeduct(ctx context.Context, cfg *Config, plan *Plan) []EnqueueResult {
	task, err := NewDeductTask(plan)
	if err != nil {
		return []EnqueueResult{{Side: cfg.MigrationPhase.Primary(), Error: err}}
	}
	taskID := DeductTaskID(plan.MerchantID, plan.BizNo, plan.Version)
	targets := cfg.MigrationPhase.WriteTargets()
	results := make([]EnqueueResult, 0, len(targets))
	for _, side := range targets {
		results = append(results, EnqueueResult{Side: side, Error: h.enqueueOne(ctx, cfg, side, task, taskID, plan.ExecuteAt)})
	}
	return results
}

// enqueueOne enqueues task to one side with a short retry loop.
func (h *QueueHub) enqueueOne(ctx context.Context, cfg *Config, side Side, task *asynq.Task, taskID string, processAt time.Time) error {
	h.mu.RLock()
	s, ok := h.sides[side]
	h.mu.RUnlock()
	if !ok {
		return fmt.Errorf("paymentplan: redis side %q not connected", side)
	}
	opts := []asynq.Option{
		asynq.Queue(cfg.Queue),
		asynq.TaskID(taskID),
		asynq.ProcessAt(processAt),
		asynq.MaxRetry(5),
		asynq.Retention(2 * time.Hour),
	}
	attempts := cfg.EnqueueRetries + 1
	var err error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(i) * 100 * time.Millisecond):
			}
		}
		_, err = s.client.EnqueueContext(ctx, task, opts...)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, asynq.ErrTaskIDConflict):
			// Already enqueued on this side: idempotent success.
			return nil
		}
	}
	return err
}

// DeleteCandidate removes the deduction candidate of the given plan
// version from every connected Redis side. Deletion is best-effort
// hygiene: the PostgreSQL state check in the deduction handler is the
// authoritative guard against stale candidates.
func (h *QueueHub) DeleteCandidate(ctx context.Context, cfg *Config, merchantID, bizNo string, version int64) {
	taskID := DeductTaskID(merchantID, bizNo, version)
	h.mu.RLock()
	sides := make([]*redisSide, 0, len(h.sides))
	for _, s := range h.sides {
		sides = append(sides, s)
	}
	h.mu.RUnlock()
	for _, s := range sides {
		if err := s.inspector.DeleteTask(cfg.Queue, taskID); err != nil &&
			!errors.Is(err, asynq.ErrTaskNotFound) && !errors.Is(err, asynq.ErrQueueNotFound) {
			log.Printf("paymentplan: delete candidate %s on %s: %v", taskID, s.name, err)
		}
	}
}

// QueueDepths reports the number of tasks visible in each side's queue
// (pending+scheduled+retry), for observability during the migration.
func (h *QueueHub) QueueDepths(cfg *Config) map[string]int {
	depths := make(map[string]int)
	h.mu.RLock()
	defer h.mu.RUnlock()
	for side, s := range h.sides {
		info, err := s.inspector.GetQueueInfo(cfg.Queue)
		if err != nil {
			depths[string(side)] = -1
			continue
		}
		depths[string(side)] = info.Pending + info.Scheduled + info.Retry
	}
	return depths
}
