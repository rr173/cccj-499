package paymentplan

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Plan lifecycle statuses.
const (
	StatusScheduled = "scheduled"
	StatusCancelled = "cancelled"
	StatusCharged   = "charged"
)

// Plan is a scheduled deduction for one (merchant_id, biz_no) pair.
//
// A new version is minted on every schedule and reschedule; the version
// identifies "one valid plan" for the purpose of exactly-once deduction.
type Plan struct {
	MerchantID  string    `json:"merchant_id"`
	BizNo       string    `json:"biz_no"`
	Version     int64     `json:"version"`
	AmountCents int64     `json:"amount_cents"`
	ExecuteAt   time.Time `json:"execute_at"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// LedgerEntry is one executed deduction in the PostgreSQL test ledger.
type LedgerEntry struct {
	ID          int64     `json:"id"`
	MerchantID  string    `json:"merchant_id"`
	BizNo       string    `json:"biz_no"`
	PlanVersion int64     `json:"plan_version"`
	AmountCents int64     `json:"amount_cents"`
	ChargedAt   time.Time `json:"charged_at"`
}

// PlanEvent is an audit-trail record written transactionally with every
// plan mutation. It lets verifiers reconstruct the exact history of every
// plan version.
type PlanEvent struct {
	ID         int64     `json:"id"`
	MerchantID string    `json:"merchant_id"`
	BizNo      string    `json:"biz_no"`
	Version    int64     `json:"version"`
	Event      string    `json:"event"`
	ExecuteAt  time.Time `json:"execute_at"`
	At         time.Time `json:"at"`
}

// Plan event types.
const (
	EventScheduled   = "scheduled"
	EventRescheduled = "rescheduled"
	EventCancelled   = "cancelled"
	EventCharged     = "charged"
)

// Store errors mapped to HTTP statuses by the API layer.
var (
	// ErrPlanExists is returned when scheduling a plan that is already active.
	ErrPlanExists = errors.New("paymentplan: an active plan already exists for this merchant and biz_no")
	// ErrPlanNotFound is returned when no plan exists for the key at all.
	ErrPlanNotFound = errors.New("paymentplan: plan not found")
	// ErrPlanNotActive is returned when the plan exists but is not in
	// scheduled status (already cancelled or charged).
	ErrPlanNotActive = errors.New("paymentplan: plan is not active")
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS payment_plans (
    merchant_id  text        NOT NULL,
    biz_no       text        NOT NULL,
    version      bigint      NOT NULL,
    amount_cents bigint      NOT NULL,
    execute_at   timestamptz NOT NULL,
    status       text        NOT NULL CHECK (status IN ('scheduled','cancelled','charged')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, biz_no)
);

CREATE TABLE IF NOT EXISTS deduction_ledger (
    id           bigserial   PRIMARY KEY,
    merchant_id  text        NOT NULL,
    biz_no       text        NOT NULL,
    plan_version bigint      NOT NULL,
    amount_cents bigint      NOT NULL,
    charged_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (merchant_id, biz_no, plan_version)
);

CREATE TABLE IF NOT EXISTS plan_events (
    id          bigserial   PRIMARY KEY,
    merchant_id text        NOT NULL,
    biz_no      text        NOT NULL,
    version     bigint      NOT NULL,
    event       text        NOT NULL,
    execute_at  timestamptz NOT NULL,
    at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS plan_events_key_idx ON plan_events (merchant_id, biz_no, version);
`

// Store is the PostgreSQL-backed source of truth for plans and the
// deduction ledger.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore connects to PostgreSQL, waits for the server to accept
// connections and ensures the schema exists.
func NewStore(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: parse postgres dsn: %w", err)
	}
	// Wait for the server with a bounded retry loop so the service can
	// start in any container order.
	deadline := time.Now().Add(60 * time.Second)
	for {
		err = pool.Ping(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			pool.Close()
			return nil, fmt.Errorf("paymentplan: postgres not reachable: %w", err)
		}
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	if _, err := pool.Exec(ctx, schemaSQL); err != nil {
		pool.Close()
		return nil, fmt.Errorf("paymentplan: ensure schema: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close releases the connection pool.
func (s *Store) Close() { s.pool.Close() }

// Schedule creates a new plan, or revives a terminated one (cancelled or
// charged) as a fresh version. It returns ErrPlanExists if an active plan
// already exists for the key.
func (s *Store) Schedule(ctx context.Context, merchantID, bizNo string, amountCents int64, executeAt time.Time) (*Plan, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	row := tx.QueryRow(ctx, `
INSERT INTO payment_plans AS p (merchant_id, biz_no, version, amount_cents, execute_at, status)
VALUES ($1, $2, 1, $3, $4, 'scheduled')
ON CONFLICT (merchant_id, biz_no) DO UPDATE
    SET version = p.version + 1, amount_cents = EXCLUDED.amount_cents,
        execute_at = EXCLUDED.execute_at, status = 'scheduled', updated_at = now()
    WHERE p.status <> 'scheduled'
RETURNING version, created_at, updated_at`,
		merchantID, bizNo, amountCents, executeAt)
	plan := &Plan{MerchantID: merchantID, BizNo: bizNo, AmountCents: amountCents, ExecuteAt: executeAt, Status: StatusScheduled}
	if err := row.Scan(&plan.Version, &plan.CreatedAt, &plan.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPlanExists
		}
		return nil, fmt.Errorf("paymentplan: schedule: %w", err)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO plan_events (merchant_id, biz_no, version, event, execute_at)
VALUES ($1, $2, $3, $4, $5)`,
		merchantID, bizNo, plan.Version, EventScheduled, executeAt); err != nil {
		return nil, fmt.Errorf("paymentplan: schedule: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("paymentplan: schedule: %w", err)
	}
	return plan, nil
}

// Reschedule moves an active plan to a new execution time (and optionally
// a new amount), minting a new version. It returns the superseded version
// and its execution time so the caller can retire stale queue candidates.
func (s *Store) Reschedule(ctx context.Context, merchantID, bizNo string, amountCents *int64, executeAt time.Time) (plan *Plan, oldVersion int64, oldExecuteAt time.Time, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, 0, time.Time{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	var prevVersion int64
	var prevExecuteAt time.Time
	var prevAmount int64
	err = tx.QueryRow(ctx, `
SELECT version, amount_cents, execute_at FROM payment_plans
WHERE merchant_id = $1 AND biz_no = $2
FOR UPDATE`,
		merchantID, bizNo).Scan(&prevVersion, &prevAmount, &prevExecuteAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, time.Time{}, ErrPlanNotFound
		}
		return nil, 0, time.Time{}, fmt.Errorf("paymentplan: reschedule: %w", err)
	}
	if amountCents == nil {
		amountCents = &prevAmount
	}
	plan = &Plan{MerchantID: merchantID, BizNo: bizNo, AmountCents: *amountCents, ExecuteAt: executeAt, Status: StatusScheduled}
	err = tx.QueryRow(ctx, `
UPDATE payment_plans
SET version = version + 1, amount_cents = $3, execute_at = $4, status = 'scheduled', updated_at = now()
WHERE merchant_id = $1 AND biz_no = $2 AND status = 'scheduled'
RETURNING created_at, updated_at`,
		merchantID, bizNo, *amountCents, executeAt).Scan(&plan.CreatedAt, &plan.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, 0, time.Time{}, ErrPlanNotActive
		}
		return nil, 0, time.Time{}, fmt.Errorf("paymentplan: reschedule: %w", err)
	}
	plan.Version = prevVersion + 1
	if _, err := tx.Exec(ctx, `
INSERT INTO plan_events (merchant_id, biz_no, version, event, execute_at)
VALUES ($1, $2, $3, $4, $5)`,
		merchantID, bizNo, plan.Version, EventRescheduled, executeAt); err != nil {
		return nil, 0, time.Time{}, fmt.Errorf("paymentplan: reschedule: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, 0, time.Time{}, fmt.Errorf("paymentplan: reschedule: %w", err)
	}
	return plan, prevVersion, prevExecuteAt, nil
}

// Cancel terminates an active plan. A plan that already reached its
// execution and was charged, or that was already cancelled, yields
// ErrPlanNotActive; a missing plan yields ErrPlanNotFound.
func (s *Store) Cancel(ctx context.Context, merchantID, bizNo string) (*Plan, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	plan := &Plan{MerchantID: merchantID, BizNo: bizNo}
	err = tx.QueryRow(ctx, `
SELECT version, amount_cents, execute_at, status, created_at, updated_at FROM payment_plans
WHERE merchant_id = $1 AND biz_no = $2
FOR UPDATE`,
		merchantID, bizNo).Scan(&plan.Version, &plan.AmountCents, &plan.ExecuteAt, &plan.Status, &plan.CreatedAt, &plan.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPlanNotFound
		}
		return nil, fmt.Errorf("paymentplan: cancel: %w", err)
	}
	tag, err := tx.Exec(ctx, `
UPDATE payment_plans SET status = 'cancelled', updated_at = now()
WHERE merchant_id = $1 AND biz_no = $2 AND status = 'scheduled'`,
		merchantID, bizNo)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: cancel: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrPlanNotActive
	}
	plan.Status = StatusCancelled
	if _, err := tx.Exec(ctx, `
INSERT INTO plan_events (merchant_id, biz_no, version, event, execute_at)
VALUES ($1, $2, $3, $4, $5)`,
		merchantID, bizNo, plan.Version, EventCancelled, plan.ExecuteAt); err != nil {
		return nil, fmt.Errorf("paymentplan: cancel: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("paymentplan: cancel: %w", err)
	}
	return plan, nil
}

// Get returns the current plan for the key, or ErrPlanNotFound.
func (s *Store) Get(ctx context.Context, merchantID, bizNo string) (*Plan, error) {
	plan := &Plan{}
	err := s.pool.QueryRow(ctx, `
SELECT merchant_id, biz_no, version, amount_cents, execute_at, status, created_at, updated_at
FROM payment_plans WHERE merchant_id = $1 AND biz_no = $2`,
		merchantID, bizNo).Scan(&plan.MerchantID, &plan.BizNo, &plan.Version,
		&plan.AmountCents, &plan.ExecuteAt, &plan.Status, &plan.CreatedAt, &plan.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPlanNotFound
		}
		return nil, fmt.Errorf("paymentplan: get: %w", err)
	}
	return plan, nil
}

// Charge atomically executes the deduction for exactly one plan version.
//
// The update only succeeds if the plan is still scheduled at the same
// version and execution time recorded in the queue candidate; a cancelled
// or rescheduled plan makes it a no-op. The ledger insert is protected by
// a uniqueness constraint, so concurrent candidates (dual-write, retries)
// can never produce a second deduction. It reports whether this call
// performed the deduction.
func (s *Store) Charge(ctx context.Context, merchantID, bizNo string, version int64, executeAt time.Time) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	var amount int64
	err = tx.QueryRow(ctx, `
UPDATE payment_plans SET status = 'charged', updated_at = now()
WHERE merchant_id = $1 AND biz_no = $2 AND version = $3 AND execute_at = $4 AND status = 'scheduled'
RETURNING amount_cents`,
		merchantID, bizNo, version, executeAt).Scan(&amount)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Stale or duplicate candidate: nothing to do.
			return false, nil
		}
		return false, fmt.Errorf("paymentplan: charge: %w", err)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO deduction_ledger (merchant_id, biz_no, plan_version, amount_cents)
VALUES ($1, $2, $3, $4)
ON CONFLICT (merchant_id, biz_no, plan_version) DO NOTHING`,
		merchantID, bizNo, version, amount); err != nil {
		return false, fmt.Errorf("paymentplan: charge: %w", err)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO plan_events (merchant_id, biz_no, version, event, execute_at)
VALUES ($1, $2, $3, $4, $5)`,
		merchantID, bizNo, version, EventCharged, executeAt); err != nil {
		return false, fmt.Errorf("paymentplan: charge: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("paymentplan: charge: %w", err)
	}
	return true, nil
}

// ListPending returns plans still in scheduled status whose execution time
// is before cutoff. The reconciler uses it to (re)materialize queue
// candidates in every write target of the current migration phase.
func (s *Store) ListPending(ctx context.Context, cutoff time.Time, limit int) ([]*Plan, error) {
	rows, err := s.pool.Query(ctx, `
SELECT merchant_id, biz_no, version, amount_cents, execute_at, status, created_at, updated_at
FROM payment_plans
WHERE status = 'scheduled' AND execute_at < $1
ORDER BY execute_at
LIMIT $2`, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: list pending: %w", err)
	}
	defer rows.Close()
	var plans []*Plan
	for rows.Next() {
		plan := &Plan{}
		if err := rows.Scan(&plan.MerchantID, &plan.BizNo, &plan.Version, &plan.AmountCents,
			&plan.ExecuteAt, &plan.Status, &plan.CreatedAt, &plan.UpdatedAt); err != nil {
			return nil, fmt.Errorf("paymentplan: list pending: %w", err)
		}
		plans = append(plans, plan)
	}
	return plans, rows.Err()
}

// Ledger returns all ledger entries for one plan key, ordered by id.
func (s *Store) Ledger(ctx context.Context, merchantID, bizNo string) ([]LedgerEntry, error) {
	rows, err := s.pool.Query(ctx, `
SELECT id, merchant_id, biz_no, plan_version, amount_cents, charged_at
FROM deduction_ledger WHERE merchant_id = $1 AND biz_no = $2 ORDER BY id`,
		merchantID, bizNo)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: ledger: %w", err)
	}
	defer rows.Close()
	var entries []LedgerEntry
	for rows.Next() {
		var e LedgerEntry
		if err := rows.Scan(&e.ID, &e.MerchantID, &e.BizNo, &e.PlanVersion, &e.AmountCents, &e.ChargedAt); err != nil {
			return nil, fmt.Errorf("paymentplan: ledger: %w", err)
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// AllLedger returns every ledger entry (used by the acceptance verifier).
func (s *Store) AllLedger(ctx context.Context) ([]LedgerEntry, error) {
	rows, err := s.pool.Query(ctx, `
SELECT id, merchant_id, biz_no, plan_version, amount_cents, charged_at
FROM deduction_ledger ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: all ledger: %w", err)
	}
	defer rows.Close()
	var entries []LedgerEntry
	for rows.Next() {
		var e LedgerEntry
		if err := rows.Scan(&e.ID, &e.MerchantID, &e.BizNo, &e.PlanVersion, &e.AmountCents, &e.ChargedAt); err != nil {
			return nil, fmt.Errorf("paymentplan: all ledger: %w", err)
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// AllPlans returns the final state of every plan (used by the verifier).
func (s *Store) AllPlans(ctx context.Context) ([]*Plan, error) {
	rows, err := s.pool.Query(ctx, `
SELECT merchant_id, biz_no, version, amount_cents, execute_at, status, created_at, updated_at
FROM payment_plans ORDER BY merchant_id, biz_no`)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: all plans: %w", err)
	}
	defer rows.Close()
	var plans []*Plan
	for rows.Next() {
		plan := &Plan{}
		if err := rows.Scan(&plan.MerchantID, &plan.BizNo, &plan.Version, &plan.AmountCents,
			&plan.ExecuteAt, &plan.Status, &plan.CreatedAt, &plan.UpdatedAt); err != nil {
			return nil, fmt.Errorf("paymentplan: all plans: %w", err)
		}
		plans = append(plans, plan)
	}
	return plans, rows.Err()
}

// AllEvents returns the full audit trail (used by the verifier).
func (s *Store) AllEvents(ctx context.Context) ([]PlanEvent, error) {
	rows, err := s.pool.Query(ctx, `
SELECT id, merchant_id, biz_no, version, event, execute_at, at
FROM plan_events ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: all events: %w", err)
	}
	defer rows.Close()
	var events []PlanEvent
	for rows.Next() {
		var e PlanEvent
		if err := rows.Scan(&e.ID, &e.MerchantID, &e.BizNo, &e.Version, &e.Event, &e.ExecuteAt, &e.At); err != nil {
			return nil, fmt.Errorf("paymentplan: all events: %w", err)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// CountUnchargedDue returns the number of plans that are still scheduled
// although their execution time passed before cutoff. The verifier uses it
// to confirm the system settled (zero) before checking the ledger.
func (s *Store) CountUnchargedDue(ctx context.Context, cutoff time.Time) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `
SELECT count(*) FROM payment_plans WHERE status = 'scheduled' AND execute_at < $1`, cutoff).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("paymentplan: count uncharged due: %w", err)
	}
	return n, nil
}
