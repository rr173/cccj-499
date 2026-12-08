package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

// resetPostgres drops every payment-plan table so the next service start
// re-creates a clean schema.
func resetPostgres(ctx context.Context, dsn string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, `
DROP TABLE IF EXISTS deduction_ledger;
DROP TABLE IF EXISTS plan_events;
DROP TABLE IF EXISTS payment_plans;`)
	return err
}

// cmdReset drops all payment-plan tables in PostgreSQL and flushes both
// Redis instances, so an acceptance run starts from a clean slate.
func cmdReset(args []string) {
	fs := flag.NewFlagSet("reset", flag.ExitOnError)
	dsn := fs.String("dsn", envOr("PAYSTRESS_DSN", ""), "PostgreSQL DSN")
	redisOld := fs.String("redis-old", envOr("PAYSTRESS_REDIS_OLD", ""), "old Redis address")
	redisNew := fs.String("redis-new", envOr("PAYSTRESS_REDIS_NEW", ""), "new Redis address")
	fs.Parse(args)
	if *dsn == "" || *redisOld == "" || *redisNew == "" {
		fmt.Fprintln(os.Stderr, "-dsn, -redis-old and -redis-new are required")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := resetPostgres(ctx, *dsn); err != nil {
		fmt.Fprintln(os.Stderr, "reset postgres:", err)
		os.Exit(1)
	}
	for _, addr := range []string{*redisOld, *redisNew} {
		rc := redis.NewClient(&redis.Options{Addr: addr})
		if err := rc.FlushAll(ctx).Err(); err != nil {
			fmt.Fprintf(os.Stderr, "flush redis %s: %v\n", addr, err)
			os.Exit(1)
		}
		rc.Close()
	}
	fmt.Println("[reset] postgres tables dropped, both redis instances flushed")
}
