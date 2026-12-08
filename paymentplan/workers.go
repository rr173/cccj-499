package paymentplan

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
)

// WorkerManager runs one asynq server per active Redis side and follows
// migration phase changes: servers for newly required sides are started
// before superfluous ones are gracefully shut down, so deductions keep
// flowing throughout the migration.
type WorkerManager struct {
	cfg     *ConfigManager
	handler *DeductionHandler

	mu      sync.Mutex
	servers map[Side]*workerServer
	stopped bool
}

type workerServer struct {
	server *asynq.Server
	done   chan struct{}
}

// NewWorkerManager builds a WorkerManager driven by cfg. It starts
// following configuration swaps immediately; call Start to actually
// launch the servers.
func NewWorkerManager(cfg *ConfigManager, handler *DeductionHandler) *WorkerManager {
	return &WorkerManager{
		cfg:     cfg,
		handler: handler,
		servers: make(map[Side]*workerServer),
	}
}

// Start launches the servers required by the current phase and subscribes
// to configuration swaps to adjust the set on every phase transition.
func (m *WorkerManager) Start() {
	m.cfg.OnSwap(func(newCfg, oldCfg *Config) {
		m.reconcile(newCfg)
	})
	m.reconcile(m.cfg.Get())
}

// reconcile brings the running server set in line with cfg.
func (m *WorkerManager) reconcile(cfg *Config) {
	want := make(map[Side]bool)
	for _, side := range cfg.MigrationPhase.WorkerSides() {
		want[side] = true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return
	}
	// Start missing sides first so coverage never dips.
	for side := range want {
		if _, ok := m.servers[side]; ok {
			continue
		}
		m.startLocked(cfg, side)
	}
	// Then gracefully stop sides no longer required, without blocking the
	// configuration swap: draining happens in the background.
	for side, ws := range m.servers {
		if !want[side] {
			log.Printf("paymentplan: draining %s redis worker (phase %s)", side, cfg.MigrationPhase)
			delete(m.servers, side)
			go func() { ws.server.Shutdown() }()
		}
	}
}

func (m *WorkerManager) startLocked(cfg *Config, side Side) {
	var rc RedisConfig
	switch side {
	case SideOld:
		rc = cfg.Redis.Old
	case SideNew:
		rc = cfg.Redis.New
	}
	uc := redis.NewClient(&redis.Options{Addr: rc.Addr, Password: rc.Password, DB: rc.DB})
	srv := asynq.NewServerFromRedisClient(uc, asynq.Config{
		Concurrency: cfg.WorkerConcurrency,
		Queues:      map[string]int{cfg.Queue: 1},
		// Check the scheduled set promptly so deductions land close to
		// their requested execution time.
		DelayedTaskCheckInterval: time.Second,
		// Keep the processor quiet about expected neutralizations.
		ErrorHandler: asynq.ErrorHandlerFunc(func(ctx context.Context, task *asynq.Task, err error) {
			log.Printf("paymentplan: task %s failed on %s: %v", task.Type(), side, err)
		}),
	})
	ws := &workerServer{server: srv, done: make(chan struct{})}
	m.servers[side] = ws
	go func() {
		defer close(ws.done)
		defer uc.Close()
		if err := srv.Run(m.handler); err != nil {
			log.Printf("paymentplan: %s redis worker exited: %v", side, err)
		}
	}()
	log.Printf("paymentplan: started %s redis worker (phase %s)", side, cfg.MigrationPhase)
}

// Shutdown gracefully stops all servers.
func (m *WorkerManager) Shutdown() {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return
	}
	m.stopped = true
	servers := make([]*workerServer, 0, len(m.servers))
	for _, ws := range m.servers {
		servers = append(servers, ws)
		go func() { ws.server.Shutdown() }()
	}
	m.servers = make(map[Side]*workerServer)
	m.mu.Unlock()
	for _, ws := range servers {
		select {
		case <-ws.done:
		case <-time.After(15 * time.Second):
		}
	}
}
