package paymentplan

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// These tests run against a real PostgreSQL when PAYMENTPLAN_TEST_DSN is
// set; otherwise they are skipped.

func testStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("PAYMENTPLAN_TEST_DSN")
	if dsn == "" {
		t.Skip("PAYMENTPLAN_TEST_DSN not set; skipping integration test")
	}
	ctx := context.Background()
	store, err := NewStore(ctx, dsn)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	// Clean slate per test.
	if _, err := store.pool.Exec(ctx, `
		TRUNCATE deduction_ledger, plan_events, payment_plans`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	t.Cleanup(store.Close)
	return store
}

func TestStoreScheduleAndCharge(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	execAt := time.Now().Add(time.Minute).UTC().Truncate(time.Microsecond)

	plan, err := store.Schedule(ctx, "m1", "B1", 500, execAt)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if plan.Version != 1 || plan.Status != StatusScheduled {
		t.Errorf("unexpected plan: %+v", plan)
	}

	// A second schedule on the active plan must conflict.
	if _, err := store.Schedule(ctx, "m1", "B1", 500, execAt); !errors.Is(err, ErrPlanExists) {
		t.Errorf("second Schedule: got %v, want ErrPlanExists", err)
	}

	// Same biz_no under a different merchant is independent.
	if _, err := store.Schedule(ctx, "m2", "B1", 700, execAt); err != nil {
		t.Errorf("Schedule for other merchant: %v", err)
	}

	// Charge with the wrong version is a no-op.
	charged, err := store.Charge(ctx, "m1", "B1", 99, execAt)
	if err != nil || charged {
		t.Errorf("Charge wrong version: charged=%v err=%v", charged, err)
	}

	// Charge with the right version works exactly once.
	charged, err = store.Charge(ctx, "m1", "B1", 1, execAt)
	if err != nil || !charged {
		t.Errorf("Charge: charged=%v err=%v", charged, err)
	}
	charged, err = store.Charge(ctx, "m1", "B1", 1, execAt)
	if err != nil || charged {
		t.Errorf("duplicate Charge: charged=%v err=%v", charged, err)
	}

	entries, err := store.Ledger(ctx, "m1", "B1")
	if err != nil {
		t.Fatalf("Ledger: %v", err)
	}
	if len(entries) != 1 || entries[0].AmountCents != 500 || entries[0].PlanVersion != 1 {
		t.Errorf("unexpected ledger: %+v", entries)
	}

	// After the charge, scheduling again mints a fresh version.
	plan, err = store.Schedule(ctx, "m1", "B1", 900, execAt)
	if err != nil {
		t.Fatalf("re-Schedule after charge: %v", err)
	}
	if plan.Version != 2 {
		t.Errorf("re-scheduled version = %d, want 2", plan.Version)
	}
}

func TestStoreCancel(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	execAt := time.Now().Add(time.Minute).UTC().Truncate(time.Microsecond)

	if _, err := store.Schedule(ctx, "m1", "B2", 500, execAt); err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	plan, err := store.Cancel(ctx, "m1", "B2")
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if plan.Status != StatusCancelled {
		t.Errorf("status = %s, want cancelled", plan.Status)
	}

	// A cancelled plan must not be chargeable.
	charged, err := store.Charge(ctx, "m1", "B2", 1, execAt)
	if err != nil || charged {
		t.Errorf("Charge after cancel: charged=%v err=%v", charged, err)
	}

	// Cancelling twice fails.
	if _, err := store.Cancel(ctx, "m1", "B2"); !errors.Is(err, ErrPlanNotActive) {
		t.Errorf("second Cancel: got %v, want ErrPlanNotActive", err)
	}
	// Cancelling a missing plan fails.
	if _, err := store.Cancel(ctx, "m1", "nope"); !errors.Is(err, ErrPlanNotFound) {
		t.Errorf("Cancel missing: got %v, want ErrPlanNotFound", err)
	}
}

func TestStoreReschedule(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	execAt1 := time.Now().Add(time.Minute).UTC().Truncate(time.Microsecond)
	execAt2 := time.Now().Add(2 * time.Minute).UTC().Truncate(time.Microsecond)

	if _, err := store.Schedule(ctx, "m1", "B3", 500, execAt1); err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	plan, oldVersion, oldExecuteAt, err := store.Reschedule(ctx, "m1", "B3", nil, execAt2)
	if err != nil {
		t.Fatalf("Reschedule: %v", err)
	}
	if plan.Version != 2 || oldVersion != 1 || !oldExecuteAt.Equal(execAt1) {
		t.Errorf("reschedule: plan=%+v oldVersion=%d oldExecuteAt=%v", plan, oldVersion, oldExecuteAt)
	}

	// The old candidate is neutralized.
	charged, err := store.Charge(ctx, "m1", "B3", 1, execAt1)
	if err != nil || charged {
		t.Errorf("Charge old version: charged=%v err=%v", charged, err)
	}
	// The new candidate works.
	charged, err = store.Charge(ctx, "m1", "B3", 2, execAt2)
	if err != nil || !charged {
		t.Errorf("Charge new version: charged=%v err=%v", charged, err)
	}

	// Rescheduling a charged plan fails.
	if _, _, _, err := store.Reschedule(ctx, "m1", "B3", nil, execAt2); !errors.Is(err, ErrPlanNotActive) {
		t.Errorf("Reschedule charged: got %v, want ErrPlanNotActive", err)
	}
	// Rescheduling a missing plan fails.
	if _, _, _, err := store.Reschedule(ctx, "m1", "nope", nil, execAt2); !errors.Is(err, ErrPlanNotFound) {
		t.Errorf("Reschedule missing: got %v, want ErrPlanNotFound", err)
	}
}

func TestStoreChargeRace(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	execAt := time.Now().UTC().Truncate(time.Microsecond)

	if _, err := store.Schedule(ctx, "m1", "B4", 500, execAt); err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	// Hammer the same candidate from many goroutines, as the dual-write
	// migration does: exactly one may win.
	const n = 32
	results := make(chan bool, n)
	for i := 0; i < n; i++ {
		go func() {
			charged, err := store.Charge(ctx, "m1", "B4", 1, execAt)
			if err != nil {
				t.Errorf("Charge: %v", err)
			}
			results <- charged
		}()
	}
	wins := 0
	for i := 0; i < n; i++ {
		if <-results {
			wins++
		}
	}
	if wins != 1 {
		t.Errorf("%d concurrent charges won, want exactly 1", wins)
	}
	entries, err := store.Ledger(ctx, "m1", "B4")
	if err != nil {
		t.Fatalf("Ledger: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("ledger has %d entries, want 1", len(entries))
	}
}
