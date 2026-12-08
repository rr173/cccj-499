// Copyright 2026 Kentaro Hibino. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

// Package paymentplan implements a scheduled-deduction ("payment plan")
// service on top of asynq with online queue migration support.
//
// The service lets users schedule, reschedule and cancel a deduction plan
// identified by a (merchant_id, biz_no) pair. The same biz_no under
// different merchants is fully isolated.
//
// While a migration is in progress, every mutation is written to two
// independent Redis queues (dual-write). A migration phase machine
// (old_only -> dual_write -> cutover -> new_only) controls which Redis
// instances receive writes and which side is the primary. The phase can be
// switched at runtime through an admin endpoint or by smoothly reloading
// the configuration file (SIGHUP or POST /admin/config/reload) without
// dropping in-flight requests.
//
// The actual deduction is performed by an asynq worker which writes to an
// independent PostgreSQL ledger. PostgreSQL is the source of truth for
// plan state; Redis only carries execution candidates. Exactly-once
// deduction per valid plan is enforced by a conditional state transition
// and a uniqueness constraint in PostgreSQL, so duplicate candidates
// produced by the dual-write (or by retries) are harmless.
package paymentplan
