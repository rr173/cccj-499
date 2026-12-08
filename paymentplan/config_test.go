package paymentplan

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParsePhase(t *testing.T) {
	for _, s := range []string{"old_only", "dual_write", "cutover", "new_only"} {
		if _, err := ParsePhase(s); err != nil {
			t.Errorf("ParsePhase(%q) returned error: %v", s, err)
		}
	}
	if _, err := ParsePhase("bogus"); err == nil {
		t.Error("ParsePhase(bogus) did not return an error")
	}
}

func TestPhaseWriteTargetsAndPrimary(t *testing.T) {
	tests := []struct {
		phase   Phase
		targets []Side
		primary Side
		workers []Side
	}{
		{PhaseOldOnly, []Side{SideOld}, SideOld, []Side{SideOld}},
		{PhaseDualWrite, []Side{SideOld, SideNew}, SideOld, []Side{SideOld, SideNew}},
		{PhaseCutover, []Side{SideNew, SideOld}, SideNew, []Side{SideOld, SideNew}},
		{PhaseNewOnly, []Side{SideNew}, SideNew, []Side{SideNew}},
	}
	for _, tt := range tests {
		got := tt.phase.WriteTargets()
		if len(got) != len(tt.targets) {
			t.Fatalf("%s.WriteTargets() = %v, want %v", tt.phase, got, tt.targets)
		}
		for i := range got {
			if got[i] != tt.targets[i] {
				t.Fatalf("%s.WriteTargets() = %v, want %v", tt.phase, got, tt.targets)
			}
		}
		if p := tt.phase.Primary(); p != tt.primary {
			t.Errorf("%s.Primary() = %s, want %s", tt.phase, p, tt.primary)
		}
		if w := tt.phase.WorkerSides(); len(w) != len(tt.workers) {
			t.Errorf("%s.WorkerSides() = %v, want %v", tt.phase, w, tt.workers)
		}
	}
}

const testConfigJSON = `{
  "http_addr": ":9999",
  "queue": "payments",
  "migration_phase": "old_only",
  "redis": {"old": {"addr": "127.0.0.1:1"}, "new": {"addr": "127.0.0.1:2"}},
  "postgres_dsn": "postgres://example",
  "reconcile_interval": "250ms"
}`

func writeTempConfig(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "paymentplan.json")
	if err := os.WriteFile(path, []byte(contents), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadConfig(t *testing.T) {
	cfg, err := LoadConfig(writeTempConfig(t, testConfigJSON))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.MigrationPhase != PhaseOldOnly {
		t.Errorf("phase = %s, want old_only", cfg.MigrationPhase)
	}
	if time.Duration(cfg.ReconcileInterval) != 250*time.Millisecond {
		t.Errorf("reconcile interval = %v, want 250ms", cfg.ReconcileInterval)
	}
	if cfg.WorkerConcurrency != 16 {
		t.Errorf("worker concurrency = %d, want default 16", cfg.WorkerConcurrency)
	}
}

func TestLoadConfigRejectsBadPhase(t *testing.T) {
	bad := `{"migration_phase":"sideways","redis":{"old":{"addr":"a"},"new":{"addr":"b"}},"postgres_dsn":"x"}`
	if _, err := LoadConfig(writeTempConfig(t, bad)); err == nil {
		t.Fatal("LoadConfig accepted a bad phase")
	}
}

func TestConfigManagerReloadAndSetPhase(t *testing.T) {
	path := writeTempConfig(t, testConfigJSON)
	mgr, err := NewConfigManager(path)
	if err != nil {
		t.Fatalf("NewConfigManager: %v", err)
	}

	var swaps []Phase
	mgr.OnSwap(func(newCfg, oldCfg *Config) { swaps = append(swaps, newCfg.MigrationPhase) })

	// Smooth reload picks up file edits.
	edited := `{
	  "http_addr": ":9999",
	  "queue": "payments",
	  "migration_phase": "dual_write",
	  "redis": {"old": {"addr": "127.0.0.1:1"}, "new": {"addr": "127.0.0.1:2"}},
	  "postgres_dsn": "postgres://example"
	}`
	if err := os.WriteFile(path, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := mgr.Reload()
	if err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if cfg.MigrationPhase != PhaseDualWrite {
		t.Errorf("after reload phase = %s, want dual_write", cfg.MigrationPhase)
	}

	// SetPhase swaps in memory and persists to the file.
	if _, err := mgr.SetPhase(PhaseCutover); err != nil {
		t.Fatalf("SetPhase: %v", err)
	}
	if got := mgr.Get().MigrationPhase; got != PhaseCutover {
		t.Errorf("after SetPhase phase = %s, want cutover", got)
	}
	reloaded, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig after SetPhase: %v", err)
	}
	if reloaded.MigrationPhase != PhaseCutover {
		t.Errorf("persisted phase = %s, want cutover", reloaded.MigrationPhase)
	}

	// A reload after SetPhase must keep the persisted phase.
	if _, err := mgr.Reload(); err != nil {
		t.Fatalf("Reload after SetPhase: %v", err)
	}
	if got := mgr.Get().MigrationPhase; got != PhaseCutover {
		t.Errorf("after second reload phase = %s, want cutover", got)
	}

	if len(swaps) != 3 {
		t.Errorf("got %d swap callbacks, want 3", len(swaps))
	}
}

func TestValidateKey(t *testing.T) {
	valid := []string{"m01", "B001", "a.b-c_d", "X"}
	for _, s := range valid {
		if !ValidateKey(s) {
			t.Errorf("ValidateKey(%q) = false, want true", s)
		}
	}
	invalid := []string{"", "a b", "a/b", "a:b", ".hidden", "-x", string(make([]byte, 65))}
	for _, s := range invalid {
		if ValidateKey(s) {
			t.Errorf("ValidateKey(%q) = true, want false", s)
		}
	}
}

func TestValidateScheduleInput(t *testing.T) {
	future := time.Now().Add(time.Hour)
	if err := validateScheduleInput("m1", "B1", 100, future); err != nil {
		t.Errorf("valid input rejected: %v", err)
	}
	if err := validateScheduleInput("m 1", "B1", 100, future); err != ErrInvalidMerchantID {
		t.Errorf("bad merchant: got %v", err)
	}
	if err := validateScheduleInput("m1", "B/1", 100, future); err != ErrInvalidBizNo {
		t.Errorf("bad biz_no: got %v", err)
	}
	if err := validateScheduleInput("m1", "B1", 0, future); err != ErrInvalidAmount {
		t.Errorf("zero amount: got %v", err)
	}
	if err := validateScheduleInput("m1", "B1", 100, time.Now().Add(-time.Hour)); err != ErrInvalidExecuteAt {
		t.Errorf("past execute_at: got %v", err)
	}
	if err := validateScheduleInput("m1", "B1", 100, time.Now().Add(90*24*time.Hour)); err != ErrInvalidExecuteAt {
		t.Errorf("far-future execute_at: got %v", err)
	}
}

func TestDeductTaskIDDeterministic(t *testing.T) {
	a := DeductTaskID("m1", "B1", 7)
	b := DeductTaskID("m1", "B1", 7)
	c := DeductTaskID("m1", "B1", 8)
	if a != b {
		t.Errorf("task IDs for the same version differ: %q vs %q", a, b)
	}
	if a == c {
		t.Errorf("task IDs for different versions are equal: %q", a)
	}
}
