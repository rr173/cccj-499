package paymentplan

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

// Side identifies one of the two Redis backends taking part in the
// migration.
type Side string

const (
	SideOld Side = "old"
	SideNew Side = "new"
)

// Phase is a stage of the online queue migration.
//
//	old_only:   writes go to the old Redis only; workers drain the old Redis.
//	dual_write: writes go to both Redis instances; old is still primary.
//	cutover:    writes still go to both, but new becomes primary (切流).
//	new_only:   writes go to the new Redis only; old is drained and retired.
type Phase string

const (
	PhaseOldOnly   Phase = "old_only"
	PhaseDualWrite Phase = "dual_write"
	PhaseCutover   Phase = "cutover"
	PhaseNewOnly   Phase = "new_only"
)

// ParsePhase parses a phase from its string representation.
func ParsePhase(s string) (Phase, error) {
	switch p := Phase(s); p {
	case PhaseOldOnly, PhaseDualWrite, PhaseCutover, PhaseNewOnly:
		return p, nil
	default:
		return "", fmt.Errorf("paymentplan: unknown migration phase %q", s)
	}
}

// WriteTargets returns the Redis sides that must receive every mutation in
// this phase, in enqueue order (primary first).
func (p Phase) WriteTargets() []Side {
	switch p {
	case PhaseOldOnly:
		return []Side{SideOld}
	case PhaseDualWrite:
		return []Side{SideOld, SideNew}
	case PhaseCutover:
		return []Side{SideNew, SideOld}
	case PhaseNewOnly:
		return []Side{SideNew}
	default:
		return []Side{SideOld}
	}
}

// Primary returns the side whose write failure fails a request in this
// phase. Writes to secondary sides are best-effort and repaired by the
// reconciler.
func (p Phase) Primary() Side {
	switch p {
	case PhaseCutover, PhaseNewOnly:
		return SideNew
	default:
		return SideOld
	}
}

// WorkerSides returns the sides on which deduction workers must be
// consuming in this phase.
func (p Phase) WorkerSides() []Side {
	switch p {
	case PhaseOldOnly:
		return []Side{SideOld}
	case PhaseNewOnly:
		return []Side{SideNew}
	default:
		return []Side{SideOld, SideNew}
	}
}

// Duration is a time.Duration that marshals to and from a JSON string
// such as "500ms" or "2s".
type Duration time.Duration

// UnmarshalJSON implements json.Unmarshaler.
func (d *Duration) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("paymentplan: invalid duration %q: %w", s, err)
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON implements json.Marshaler.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// RedisConfig holds connection settings for one Redis instance.
type RedisConfig struct {
	Addr     string `json:"addr"`
	Password string `json:"password,omitempty"`
	DB       int    `json:"db,omitempty"`
}

// Config is the service configuration. It is loaded from a JSON file and
// can be reloaded smoothly at runtime.
type Config struct {
	// HTTPAddr is the listen address of the public/admin HTTP API.
	HTTPAddr string `json:"http_addr"`

	// Queue is the asynq queue name carrying deduction tasks.
	Queue string `json:"queue"`

	// MigrationPhase is the current migration phase.
	MigrationPhase Phase `json:"migration_phase"`

	// Redis holds the two Redis backends participating in the migration.
	Redis struct {
		Old RedisConfig `json:"old"`
		New RedisConfig `json:"new"`
	} `json:"redis"`

	// PostgresDSN is the connection string of the PostgreSQL ledger.
	PostgresDSN string `json:"postgres_dsn"`

	// WorkerConcurrency is the per-side asynq server concurrency.
	WorkerConcurrency int `json:"worker_concurrency"`

	// ReconcileInterval is how often the reconciler ensures that every
	// live plan has its execution candidate enqueued in every write target
	// of the current phase.
	ReconcileInterval Duration `json:"reconcile_interval"`

	// EnqueueRetries is how many times a failed enqueue is retried before
	// it is left to the reconciler.
	EnqueueRetries int `json:"enqueue_retries"`
}

// Validate checks the configuration for sanity and fills in defaults.
func (c *Config) Validate() error {
	if c.HTTPAddr == "" {
		c.HTTPAddr = ":8080"
	}
	if c.Queue == "" {
		c.Queue = "payments"
	}
	if _, err := ParsePhase(string(c.MigrationPhase)); err != nil {
		return err
	}
	if c.Redis.Old.Addr == "" || c.Redis.New.Addr == "" {
		return fmt.Errorf("paymentplan: both redis.old.addr and redis.new.addr are required")
	}
	if c.PostgresDSN == "" {
		return fmt.Errorf("paymentplan: postgres_dsn is required")
	}
	if c.WorkerConcurrency <= 0 {
		c.WorkerConcurrency = 16
	}
	if c.ReconcileInterval <= 0 {
		c.ReconcileInterval = Duration(500 * time.Millisecond)
	}
	if c.EnqueueRetries < 0 {
		c.EnqueueRetries = 0
	}
	return nil
}

// LoadConfig reads and validates the configuration file at path.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("paymentplan: read config: %w", err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("paymentplan: parse config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ConfigManager holds the effective configuration and supports smooth
// reloads: a new configuration is validated and swapped in atomically, so
// in-flight requests keep using the snapshot they started with.
type ConfigManager struct {
	path string

	mu     sync.RWMutex
	cfg    *Config
	onSwap []func(newCfg, oldCfg *Config)
}

// NewConfigManager loads the initial configuration from path.
func NewConfigManager(path string) (*ConfigManager, error) {
	cfg, err := LoadConfig(path)
	if err != nil {
		return nil, err
	}
	return &ConfigManager{path: path, cfg: cfg}, nil
}

// Get returns the current configuration snapshot. The returned pointer
// must be treated as read-only.
func (m *ConfigManager) Get() *Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg
}

// OnSwap registers a callback invoked (synchronously, in registration
// order) whenever the effective configuration changes.
func (m *ConfigManager) OnSwap(fn func(newCfg, oldCfg *Config)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onSwap = append(m.onSwap, fn)
}

// Reload re-reads the configuration file and atomically swaps it in if
// valid. The previous configuration keeps serving until the swap, so a
// reload never interrupts in-flight requests.
func (m *ConfigManager) Reload() (*Config, error) {
	cfg, err := LoadConfig(m.path)
	if err != nil {
		return nil, err
	}
	m.swap(cfg)
	return cfg, nil
}

// SetPhase switches the migration phase, persists it to the configuration
// file (so that later reloads keep it) and swaps the configuration in.
// The persist and the in-memory swap are serialized under one lock so
// concurrent SetPhase calls cannot diverge the file from the live config.
func (m *ConfigManager) SetPhase(p Phase) (*Config, error) {
	if _, err := ParsePhase(string(p)); err != nil {
		return nil, err
	}
	m.mu.Lock()
	next := *m.cfg // shallow copy; only the phase differs
	next.MigrationPhase = p
	if err := m.persistLocked(&next); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	old := m.cfg
	m.cfg = &next
	callbacks := append([]func(*Config, *Config){}, m.onSwap...)
	m.mu.Unlock()
	for _, fn := range callbacks {
		fn(&next, old)
	}
	return &next, nil
}

// persistLocked atomically rewrites the configuration file with cfg
// (write to a temp file, then rename).
func (m *ConfigManager) persistLocked(cfg *Config) error {
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := m.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("paymentplan: persist config: %w", err)
	}
	if err := os.Rename(tmp, m.path); err != nil {
		return fmt.Errorf("paymentplan: persist config: %w", err)
	}
	return nil
}

func (m *ConfigManager) swap(cfg *Config) {
	m.mu.Lock()
	old := m.cfg
	m.cfg = cfg
	callbacks := append([]func(*Config, *Config){}, m.onSwap...)
	m.mu.Unlock()
	for _, fn := range callbacks {
		fn(cfg, old)
	}
}
