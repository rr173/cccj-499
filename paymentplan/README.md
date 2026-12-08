# Payment Plan Online Migration (定时扣款计划在线迁移)

A scheduled-deduction service built on [asynq](https://github.com/hibiken/asynq)
with online queue migration between two independent Redis instances.

Users **schedule (排期)**, **reschedule (改期)** and **cancel (撤销)** deduction
plans keyed by `(merchant_id, biz_no)`. During the migration every mutation is
**dual-written** to both Redis queues; a phase machine walks the system through
`old_only → dual_write → cutover → new_only` at runtime, with **smooth config
reloads** (SIGHUP or HTTP) and **zero unexpected failures** for legitimate
requests. Actual deductions are written **exactly once** to an independent
**PostgreSQL test ledger**.

## Architecture

```
        ┌────────────┐   schedule / reschedule / cancel / query
        │   clients  ├──────────────────────────────┐
        └────────────┘                              ▼
                                          ┌──────────────────┐
                                          │  paymentpland    │
                                          │  (HTTP API)      │
                                          └───────┬──────────┘
                          PostgreSQL (source of   │            asynq clients
                          truth + ledger) ◄───────┤            (dual-write)
                                  │               │
                                  │        ┌──────┴───────┐
                                  │        ▼              ▼
                                  │   redis-old      redis-new
                                  │   (asynq queue)  (asynq queue)
                                  │        │              │
                                  │        ▼              ▼
                                  │   ┌───────────────────────┐
                                  └───┤  deduction workers    │
                                      │  (asynq servers,      │
                                      │   both sides)         │
                                      └───────────────────────┘
```

* **PostgreSQL is the source of truth.** Every plan mutation is a
  conditional, transaction-safe state transition (`payment_plans`), every
  deduction lands in `deduction_ledger`, and every transition is recorded
  in `plan_events` for audit/verification.
* **Redis only carries execution candidates.** A candidate task
  (`payment:deduct`, deterministic ID `deduct:{merchant}:{biz}:{version}`)
  is a *hint* to execute version *v* of a plan at time *T*. The worker
  re-validates against PostgreSQL before charging, so stale, duplicated or
  migrated candidates are harmless.

## Correctness guarantees

| Requirement | Mechanism |
| --- | --- |
| Cancel before execution ⇒ no deduction | `cancel` commits `status='cancelled'` in PostgreSQL; the worker's conditional `UPDATE ... WHERE status='scheduled' AND version=v` matches 0 rows. The queued candidate is also deleted best-effort from both Redis instances. |
| Reschedule ⇒ old candidate never charges at the old time | `reschedule` bumps `version` in the same transaction; the old candidate's `(version, execute_at)` no longer matches. Old task IDs are deleted best-effort. |
| Exactly one deduction per valid plan | One atomic `UPDATE ... WHERE status='scheduled'` flips the plan to `charged`; `deduction_ledger` has `UNIQUE (merchant_id, biz_no, plan_version)`. Dual-write duplicates, retries and races all converge to a single row. |
| Same biz_no, different merchants are isolated | Every key, task ID, ledger row and lock is scoped by `(merchant_id, biz_no)`. |
| Zero unexpected failures during migration | Phase changes only swap an atomic config snapshot; workers for newly required sides start before old ones drain; enqueue failures on secondary sides are repaired by the reconciler. |

## Migration phases

| Phase | Writes | Primary | Workers |
| --- | --- | --- | --- |
| `old_only` | old | old | old |
| `dual_write` (持续双写) | old + new | old | old + new |
| `cutover` (切流) | old + new | **new** | old + new |
| `new_only` | new | new | new |

A write to the *primary* side failing fails the request (client retries);
a *secondary* failure is repaired asynchronously by the reconciler, which
also materializes candidates in the new Redis once the phase requires it —
that is what makes the migration "online": no stop-the-world copy.

## HTTP API

| Endpoint | Description |
| --- | --- |
| `POST /v1/plans` | Schedule: `{merchant_id, biz_no, amount_cents, execute_at}` → `201` / `409` |
| `POST /v1/plans/reschedule` | Reschedule: `{merchant_id, biz_no, execute_at, amount_cents?}` → `200` (returns `old_version`, `old_execute_at`) / `404` / `409` |
| `POST /v1/plans/cancel` | Cancel: `{merchant_id, biz_no}` → `200` / `404` / `409` |
| `GET /v1/plans?merchant_id&biz_no` | Query current plan |
| `GET /v1/ledger?merchant_id&biz_no` | Query ledger entries |
| `POST /admin/migration/phase` | Switch phase: `{"phase":"dual_write"}` (persisted to the config file) |
| `POST /admin/config/reload` | Smoothly reload the config file (also on `SIGHUP`) |
| `GET /admin/config` | Effective config + per-side queue depths |
| `GET /healthz` | Health check |

## Running the acceptance

### With Docker (two Redis + PostgreSQL + app + stress containers)

```sh
paymentplan/scripts/acceptance_docker.sh
```

or manually:

```sh
cd paymentplan/deploy
docker compose up --build --abort-on-container-exit --exit-code-from stress
```

The `stress` container generates concurrent schedule/reschedule/cancel/query
load (same `biz_no` values reused across merchants), drives the migration
(`old_only → dual_write → cutover → new_only`) with smooth config reloads in
between, waits for the system to settle, and verifies every invariant against
PostgreSQL. It exits non-zero unless **all** checks pass.

### Without Docker (local binaries)

```sh
paymentplan/scripts/acceptance_local.sh
```

Override ports/paths via env vars (`OLD_PORT`, `NEW_PORT`, `PGPORT`,
`API_ADDR`, `DURATION`, `WORKERS`, ...). The script also sends `SIGHUP`
mid-run to cover signal-driven smooth reloads.

### What the verifier checks

1. **Zero unexpected failures**: no 5xx, no transport errors, no surprising
   4xx for any legitimate request (documented 400/404/409 races are legal).
2. **Exactly-once**: no `(merchant, biz_no, version)` appears twice in the
   ledger; every ledger row has a matching charge event.
3. **Cancel safety**: a successfully cancelled version has no ledger row.
4. **Reschedule safety**: a version superseded before its `execute_at` has
   no ledger row (the old candidate never fired at the old time).
5. **Nothing dropped**: a version that stayed valid past its `execute_at`
   has exactly one ledger row; final plan states match the ledger.
6. **Tenant isolation**: per-`(merchant, biz_no)` version sequences are
   contiguous from 1, and the load provably exercised identical `biz_no`
   values under multiple merchants.

## Development

`paymentplan` is its own Go module (`github.com/hibiken/asynq/paymentplan`)
with a `replace` directive pointing at the in-repo asynq, so the core
library's dependency set stays untouched.

```sh
cd paymentplan

# unit tests (integration tests need PAYMENTPLAN_TEST_DSN)
go test ./...

# integration tests against a local PostgreSQL
PAYMENTPLAN_TEST_DSN='postgres://postgres@127.0.0.1:55432/postgres?sslmode=disable' \
  go test . -run TestStore -v
```

## Layout

```
paymentplan/
  config.go            migration phases, config file, smooth reload
  store.go             PostgreSQL: plans, ledger, audit events
  queue.go             dual-Redis hub, deterministic tasks, fan-out enqueue
  service.go           business logic + reconciler
  handler.go           deduction worker (exactly-once via PG transition)
  workers.go           per-side asynq servers following phase changes
  api.go               HTTP API + admin endpoints
  cmd/paymentpland/    the service binary
  cmd/paystress/       load generator + migration driver + verifier
  deploy/              docker-compose acceptance environment
  scripts/             acceptance runners (docker / local)
```
