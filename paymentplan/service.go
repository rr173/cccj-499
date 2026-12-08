package paymentplan

import (
	"context"
	"errors"
	"fmt"
	"log"
	"regexp"
	"time"
)

// keyPattern constrains merchant IDs and business numbers so they are safe
// to embed in deterministic asynq task IDs.
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// Validation errors returned as 400 by the API layer.
var (
	ErrInvalidMerchantID = errors.New("paymentplan: invalid merchant_id")
	ErrInvalidBizNo      = errors.New("paymentplan: invalid biz_no")
	ErrInvalidAmount     = errors.New("paymentplan: amount_cents must be in (0, 1e12]")
	ErrInvalidExecuteAt  = errors.New("paymentplan: execute_at out of allowed range")
)

const (
	maxAmountCents = int64(1_000_000_000_000) // 1e12
	maxFutureDelay = 30 * 24 * time.Hour
	maxPastDrift   = 5 * time.Minute
)

// ValidateKey checks a merchant ID or business number.
func ValidateKey(s string) bool { return keyPattern.MatchString(s) }

// Service implements the payment-plan business logic on top of the
// PostgreSQL store and the dual-Redis queue hub.
type Service struct {
	store *Store
	hub   *QueueHub
	cfg   *ConfigManager
}

// NewService builds a Service.
func NewService(store *Store, hub *QueueHub, cfg *ConfigManager) *Service {
	return &Service{store: store, hub: hub, cfg: cfg}
}

// Store exposes the underlying store (used by admin/verifier endpoints).
func (s *Service) Store() *Store { return s.store }

// Hub exposes the queue hub.
func (s *Service) Hub() *QueueHub { return s.hub }

func validateScheduleInput(merchantID, bizNo string, amountCents int64, executeAt time.Time) error {
	if !ValidateKey(merchantID) {
		return ErrInvalidMerchantID
	}
	if !ValidateKey(bizNo) {
		return ErrInvalidBizNo
	}
	if amountCents <= 0 || amountCents > maxAmountCents {
		return ErrInvalidAmount
	}
	return validateExecuteAt(executeAt)
}

func validateExecuteAt(executeAt time.Time) error {
	now := time.Now()
	if executeAt.Before(now.Add(-maxPastDrift)) || executeAt.After(now.Add(maxFutureDelay)) {
		return ErrInvalidExecuteAt
	}
	return nil
}

// publish enqueues the deduction candidate to every write target of the
// current phase. It returns an error only if the primary target failed;
// secondary failures are repaired asynchronously by the reconciler.
func (s *Service) publish(ctx context.Context, plan *Plan) error {
	cfg := s.cfg.Get()
	results := s.hub.EnqueueDeduct(ctx, cfg, plan)
	primary := cfg.MigrationPhase.Primary()
	for _, r := range results {
		if r.Error != nil {
			if r.Side == primary {
				return fmt.Errorf("paymentplan: enqueue to primary redis (%s): %w", r.Side, r.Error)
			}
			log.Printf("paymentplan: enqueue to secondary redis (%s) deferred to reconciler: %v", r.Side, r.Error)
		}
	}
	return nil
}

// Schedule registers a new deduction plan and publishes its execution
// candidate to the queue(s) selected by the current migration phase.
func (s *Service) Schedule(ctx context.Context, merchantID, bizNo string, amountCents int64, executeAt time.Time) (*Plan, error) {
	if err := validateScheduleInput(merchantID, bizNo, amountCents, executeAt); err != nil {
		return nil, err
	}
	plan, err := s.store.Schedule(ctx, merchantID, bizNo, amountCents, executeAt)
	if err != nil {
		return nil, err
	}
	if err := s.publish(ctx, plan); err != nil {
		// The plan is durably stored; the reconciler will keep retrying
		// the enqueue. Surface the failure so the client can retry too.
		return plan, err
	}
	return plan, nil
}

// Reschedule moves an active plan to a new execution time. The superseded
// queue candidate is retired from every Redis side; candidates that escape
// deletion are neutralized by the version check in the deduction handler.
// It returns the new plan together with the superseded version and its
// execution time.
func (s *Service) Reschedule(ctx context.Context, merchantID, bizNo string, amountCents *int64, executeAt time.Time) (plan *Plan, oldVersion int64, oldExecuteAt time.Time, err error) {
	if !ValidateKey(merchantID) {
		return nil, 0, time.Time{}, ErrInvalidMerchantID
	}
	if !ValidateKey(bizNo) {
		return nil, 0, time.Time{}, ErrInvalidBizNo
	}
	if amountCents != nil && (*amountCents <= 0 || *amountCents > maxAmountCents) {
		return nil, 0, time.Time{}, ErrInvalidAmount
	}
	if err := validateExecuteAt(executeAt); err != nil {
		return nil, 0, time.Time{}, err
	}
	plan, oldVersion, oldExecuteAt, err = s.store.Reschedule(ctx, merchantID, bizNo, amountCents, executeAt)
	if err != nil {
		return nil, 0, time.Time{}, err
	}
	if err := s.publish(ctx, plan); err != nil {
		return plan, oldVersion, oldExecuteAt, err
	}
	// Best-effort cleanup of the superseded candidate on all sides.
	s.hub.DeleteCandidate(ctx, s.cfg.Get(), merchantID, bizNo, oldVersion)
	return plan, oldVersion, oldExecuteAt, nil
}

// Cancel terminates an active plan and retires its queue candidate from
// every Redis side.
func (s *Service) Cancel(ctx context.Context, merchantID, bizNo string) (*Plan, error) {
	if !ValidateKey(merchantID) {
		return nil, ErrInvalidMerchantID
	}
	if !ValidateKey(bizNo) {
		return nil, ErrInvalidBizNo
	}
	plan, err := s.store.Cancel(ctx, merchantID, bizNo)
	if err != nil {
		return nil, err
	}
	s.hub.DeleteCandidate(ctx, s.cfg.Get(), merchantID, bizNo, plan.Version)
	return plan, nil
}

// Get returns the current plan for the key.
func (s *Service) Get(ctx context.Context, merchantID, bizNo string) (*Plan, error) {
	if !ValidateKey(merchantID) {
		return nil, ErrInvalidMerchantID
	}
	if !ValidateKey(bizNo) {
		return nil, ErrInvalidBizNo
	}
	return s.store.Get(ctx, merchantID, bizNo)
}

// Ledger returns the deduction ledger entries for the key.
func (s *Service) Ledger(ctx context.Context, merchantID, bizNo string) ([]LedgerEntry, error) {
	if !ValidateKey(merchantID) {
		return nil, ErrInvalidMerchantID
	}
	if !ValidateKey(bizNo) {
		return nil, ErrInvalidBizNo
	}
	return s.store.Ledger(ctx, merchantID, bizNo)
}

// RunReconciler periodically makes sure every live plan has its execution
// candidate in every write target of the current phase. It repairs
// enqueue failures, covers the crash window between the PostgreSQL commit
// and the enqueue, and materializes candidates in the new Redis when the
// migration phase starts requiring it.
func (s *Service) RunReconciler(ctx context.Context) {
	cfg := s.cfg.Get()
	interval := time.Duration(cfg.ReconcileInterval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcileOnce(ctx)
		}
	}
}

func (s *Service) reconcileOnce(ctx context.Context) {
	// Cover everything due in the past (catch-up) and a lookahead window
	// so freshly scheduled plans are repaired well before their execution.
	plans, err := s.store.ListPending(ctx, time.Now().Add(10*time.Minute), 512)
	if err != nil {
		log.Printf("paymentplan: reconciler: %v", err)
		return
	}
	for _, plan := range plans {
		if err := s.publish(ctx, plan); err != nil {
			log.Printf("paymentplan: reconciler: republish %s/%s v%d: %v",
				plan.MerchantID, plan.BizNo, plan.Version, err)
		}
	}
}
