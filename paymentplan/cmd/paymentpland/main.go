// Command paymentpland runs the payment-plan service: the HTTP API, the
// dual-Redis queue hub, the deduction workers and the reconciler.
//
// Configuration is read from a JSON file; SIGHUP or
// POST /admin/config/reload reloads it smoothly, and
// POST /admin/migration/phase switches the migration phase at runtime.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hibiken/asynq/paymentplan"
)

func main() {
	configPath := flag.String("config", envOr("PAYMENTPLAN_CONFIG", "paymentplan.json"), "path to the JSON config file")
	flag.Parse()

	logger := log.New(os.Stdout, "paymentpland ", log.LstdFlags|log.Lmicroseconds)

	cfgMgr, err := paymentplan.NewConfigManager(*configPath)
	if err != nil {
		logger.Fatalf("load config: %v", err)
	}
	cfg := cfgMgr.Get()
	logger.Printf("starting with phase=%s queue=%s", cfg.MigrationPhase, cfg.Queue)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, err := paymentplan.NewStore(ctx, cfg.PostgresDSN)
	if err != nil {
		logger.Fatalf("init store: %v", err)
	}
	defer store.Close()

	hub, err := paymentplan.NewQueueHub(cfg)
	if err != nil {
		logger.Fatalf("init queue hub: %v", err)
	}
	defer hub.Close()

	svc := paymentplan.NewService(store, hub, cfgMgr)

	// Deduction workers follow migration phase changes automatically.
	workers := paymentplan.NewWorkerManager(cfgMgr, paymentplan.NewDeductionHandler(store))
	workers.Start()
	defer workers.Shutdown()

	// The reconciler repairs enqueue gaps and materializes candidates in
	// the new Redis as the migration phase starts requiring it.
	go svc.RunReconciler(ctx)

	api := paymentplan.NewAPI(svc, cfgMgr)
	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	// SIGHUP triggers a smooth configuration reload.
	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	go func() {
		for range sighup {
			newCfg, err := cfgMgr.Reload()
			if err != nil {
				logger.Printf("config reload failed: %v", err)
				continue
			}
			if err := hub.Rebuild(newCfg); err != nil {
				logger.Printf("queue hub rebuild after reload failed: %v", err)
			}
			logger.Printf("config reloaded: phase=%s", newCfg.MigrationPhase)
		}
	}()

	go func() {
		logger.Printf("HTTP API listening on %s", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("http server: %v", err)
		}
	}()

	// Wait for termination signals.
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigterm
	logger.Printf("received %v, shutting down", sig)

	cancel() // stop the reconciler
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Printf("http shutdown: %v", err)
	}
	workers.Shutdown()
	logger.Printf("bye")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
