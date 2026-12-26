# Fishstick — Interview Prep & Refresh Guide

A 5-minute refresher for explaining Fishstick clearly months later. For the full
file map, see [docs/INDEX.md](INDEX.md).

---

## 1. The 30-second pitch

> **Fishstick** is a distributed job scheduler and execution engine written in Go
> using **only PostgreSQL** as the database, scheduler lock, dispatch queue, and
> dead-letter store — no Redis, no RabbitMQ, no separate relay process.
>
> It supports `MANUAL`, `ONCE`, and `CRON` jobs, idempotent creation and
> triggers, cooperative cancellation, lease-based crash recovery, fencing tokens
> against stale workers, and dead-letter queues. On a local 1-API / 3-worker /
> 2-scheduler / 1-watcher fleet, it absorbed 100 parallel triggers in `0.139 s`
> (`p50 17.4 ms`, `p95 63.9 ms`) and drained all 100 with zero duplicates.
> Historically (pre-migration, 9 workers, 50 ms handler), the schema sustained
> `100 jobs/s` for 60 s with `0%` failures and accepted `~2,000 triggers/s`.

---

## 2. How to read the codebase in 10 minutes

1. [cmd/api/main.go](../cmd/api/main.go) — config, DB, `router.New(Deps)`, graceful shutdown drain
2. [internal/router/router.go](../internal/router/router.go) & [internal/router/routes.go](../internal/router/routes.go) — `Deps` and all 12 `/v1` routes
3. [docs/database-schema.md](database-schema.md) — ER diagram, `job_runs` columns, ownership matrix, indexes
4. [internal/database/sqlc/queries/outbox.sql](../internal/database/sqlc/queries/outbox.sql) — `ClaimNextDispatch` (`FOR UPDATE SKIP LOCKED`) & `DeleteOutboxEvent`
5. [internal/database/dispatch.go](../internal/database/dispatch.go) — `ReadDispatch` & `DeleteDispatch`
6. [internal/service/worker/worker.go](../internal/service/worker/worker.go) — `Run(ctx)` polling loop + jittered backoff
7. [internal/service/scheduler/scheduler.go](../internal/service/scheduler/scheduler.go) — savepoint-isolated due-job scheduling
8. [internal/service/watcher/watcher.go](../internal/service/watcher/watcher.go) — expired-lease recovery & DLQ

---

## 3. Walk through one job end-to-end

1. **Create (`POST /v1/job/create`)** — validates schedule/cron/UTF-8/NUL/idempotency, inserts into `jobs`.
2. **Trigger (`POST /v1/job/trigger/:job_id` or `schedular` tick)** — **one atomic Postgres transaction**:
   - Takes `FOR SHARE` on `jobs` (so concurrent triggers don't block each other, while `UPDATE` uses `FOR UPDATE`).
   - Inserts `job_runs` (`status = 'QUEUED'`, frozen snapshot of `event_type`, `payload`, `timeout_seconds`, `retry_delay_seconds`, `max_attempts`).
   - Inserts `outbox_events` (`event_kind = 'JOB_DISPATCH'`, `status = 'PENDING'`, `available_at = NOW()`).
3. **Claim ticket (`worker` — `claimDispatch`)** — short tx runs `ClaimNextDispatch` (`FOR UPDATE SKIP LOCKED`), sets `status = 'INFLIGHT'`, `locked_by = worker_id`, `locked_until = NOW() + 30s`, returns `row.RunID`.
4. **Claim & execute (`worker` — `HandleDispatch`)** — locks `jobs` → `job_runs`, sets `RUNNING`, increments `attempt_count` & `fencing_token`, sets `lease_expires_at`, runs handler while heartbeating (and checking `CANCEL_REQUESTED`).
5. **Finish (`worker`, or `watcher` if worker died)**:
   - Success → `SUCCEEDED`
   - Failure/expiry with attempts left → `RETRY_WAIT` + delayed `outbox_events` row (`available_at = retry_at`)
   - Cancel → `CANCELLED` (`finished_at`, `cancelled_at` set; `retry_at` cleared)
   - Attempts exhausted → `FAILED` + `OPEN` row in `dead_letter_jobs`
6. **Delete ticket (`worker` — `deleteDispatch`)** — deletes from `outbox_events` **only after** `HandleDispatch` returns `nil`.

---

## 4. Top 8 interview questions & strong answers

**Q: Why use PostgreSQL as the queue instead of Redis or RabbitMQ?**
Because Postgres + Redis can't share one atomic transaction (the dual-write problem). Putting `outbox_events` in Postgres lets `job_runs` + the dispatch row commit together with zero lost or ghost messages and zero extra infrastructure. Tradeoff: it's great up to ~1,000–3,000 jobs/s; past that, MVCC/vacuum churn means you'd move the hot queue to Redis Streams, NATS, or SQS while keeping `outbox_events` as the transactional source.

**Q: How do multiple workers avoid grabbing the same job?**
`ClaimNextDispatch` uses `SELECT ... FOR UPDATE SKIP LOCKED`. Concurrent workers lock different rows and never block each other.

**Q: What if Worker A freezes, its lease expires, Worker B reclaims the run, and then Worker A wakes up?**
Every claim atomically increments `fencing_token` and sets `worker_id`. Every heartbeat, completion, retry, failure, and cancel query checks `WHERE worker_id = $1 AND fencing_token = $2` — so Worker A's stale write affects 0 rows and cannot corrupt Worker B's state.

**Q: How do you prevent deadlocks between `UPDATE job`, `worker`, and `watcher`?**
Strict global lock ordering: whenever a transaction locks both tables, it **always locks `jobs` before `job_runs`** (`database.LockJobRunForUpdate`).

**Q: Why delete the `outbox_events` row *after* `HandleDispatch` instead of inside `claimDispatch`?**
If you delete on claim and the worker crashes before claiming `job_runs`, the run is stranded in `QUEUED` forever. Keeping the row `INFLIGHT` with a 30s `locked_until` visibility timeout lets another worker reclaim it automatically; `fencing_token` makes redelivery safe.

**Q: Why snapshot `event_type`, `payload`, `timeout_seconds`, `retry_delay_seconds` onto `job_runs`?**
So editing a job definition never mutates already-queued or retrying runs mid-flight.

**Q: Why use `time.NewTimer` instead of `time.NewTicker` for worker polling?**
`Ticker` is for fixed intervals (used by `schedular` and `watcher`). The worker uses exponential backoff (`50ms → 1s` when empty, up to `10s` on errors) plus 25% random jitter so workers don't poll in lockstep. `Timer` handles changing delays cleanly and exits immediately on `ctx.Done()`.

**Q: How does idempotency work under concurrent retries?**
Global unique index on `jobs.create_idempotency_key` (create) and partial unique index on `job_runs (job_id, trigger_idempotency_key) WHERE trigger_source = 'MANUAL'` (trigger), paired with a stored `request_hash`. Same key + same hash replays the existing record; same key + different hash returns `409 IDEMPOTENCY_KEY_REUSED`.

---

## 5. Real bugs we caught & fixed (great interview stories)

1. **Double concatenated JSON on invalid UUIDs** — `pathUUID` wrote `400` and returned `nil`, so handlers continued with `uuid.Nil` and wrote a second `404 NOT_FOUND` JSON body on 5 routes. Fixed by returning the parse error without writing; covered by `TestInvalidUUIDSingleJSONError` (strict `json.NewDecoder` + `io.EOF`).
2. **`500 INTERNAL_ERROR` on raw latin-1 `Idempotency-Key` headers** — non-UTF-8 bytes passed the `<= 2048` byte check and crashed Postgres. Fixed by checking `utf8.ValidString` in `validation.Text` and before DB lookups in `service/job.go`; covered by `TestInvalidUTF8IdempotencyKey` and `TestValidUTF8IdempotencyKeyLengthBounds`.
3. **Crash window in worker dequeue** — deleting `outbox_events` in the same tx as `ReadDispatch` would drop dispatches on crash before `claimRun`. Split into `claimDispatch` → `HandleDispatch` → `deleteDispatch`.
4. **Missing enqueue on scheduled runs & retries** — code comments assumed DB triggers existed, but migrations had none. Added explicit transactional `outbox_events` inserts in `scheduler`, `worker/finish`, and `watcher`.

---

## 6. Known gaps & what you'd build next

- **Poison-pill claim cap**: add a max-claim limit on `outbox_events` so corrupt rows are logged and dead-lettered.
- **Reconciler for stranded `QUEUED`/`RETRY_WAIT` rows**: recover if an `outbox_events` row is ever deleted out-of-band.
- **Clear stale `last_error` on retry success**: `CompleteRunSucceeded` currently leaves the prior attempt's error string.
- **Scale path**: `outbox_events_dispatch_ready_idx` partial index is already in migration `00006`; next steps are tuning `autovacuum` on `outbox_events`, batching claims, and optionally adding `LISTEN/NOTIFY` for idle latency.
- **Production hardening**: authentication, rate limiting, metrics/tracing (OpenTelemetry/Prometheus), and DLQ retry/resolve write endpoints.
