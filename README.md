# Fishstick

A Go job-scheduling and execution service built entirely on **PostgreSQL** — no Redis, no RabbitMQ, no external broker, and no separate relay process.

Jobs, run history, delayed retries, dead letters, and the dispatch queue all live in one ACID database. Services coordinate through row locks (`FOR UPDATE SKIP LOCKED`), leases, and fencing tokens.

---

## Architecture

```text
                    ┌──────────────────┐
   HTTP client ───► │     cmd/api      │ (:8080)
                    └────────┬─────────┘
                             │ writes / reads
                             ▼
              ┌─────────────────────────────┐
              │         PostgreSQL          │
              │  • jobs                     │
              │  • job_runs                 │
              │  • outbox_events  (queue)   │
              │  • dead_letter_jobs         │
              └──┬───────────┬───────────┬──┘
                 │           │           │
     ┌───────────▼─┐   ┌─────▼───────┐  ┌▼────────────┐
     │cmd/schedular│   │ cmd/worker  │  │ cmd/watcher │
     │   (:8081)   │   │  (1..N)     │  │   (:8082)   │
     └─────────────┘   └─────────────┘  └─────────────┘
```

### The 5 binaries

| Command | Role | Default Port |
| --- | --- | --- |
| `cmd/migrate` | Applies Goose SQL migrations (`00001`–`00006`) and exits. | — |
| `cmd/api` | HTTP server (`main.go` → `router.New(Deps)` → `routes.go` → `handler` → `service` → `repository` → `sqlc`). | `:8080` |
| `cmd/schedular` | Polls due `ONCE`/`CRON` jobs with `FOR UPDATE SKIP LOCKED`, creates `QUEUED` runs + `outbox_events` rows atomically, advances `next_run_at`. | `:8081` *(health)* |
| `cmd/worker` | Claims `JOB_DISPATCH` rows from `outbox_events`, locks & executes `job_runs` with heartbeats and fencing tokens, deletes the queue row after handling. | — |
| `cmd/watcher` | Recovers expired `RUNNING` (retry or DLQ) and `CANCEL_REQUESTED` (`CANCELLED`) leases. | `:8082` *(health)* |

*(Note: the scheduler directory is intentionally spelled `cmd/schedular` on disk.)*

---

## Database layout & ownership

```text
jobs (1) ──► (*) job_runs (1) ──► (*) outbox_events      (queue; deleted after handling)
                          (1) ──► (0..1) dead_letter_jobs (exhausted runs)
```

| Table | `cmd/api` | `cmd/schedular` | `cmd/worker` | `cmd/watcher` |
| --- | :---: | :---: | :---: | :---: |
| **`jobs`** | RW | RW | R (lock) | R (lock) |
| **`job_runs`** | RW | W | RW | RW |
| **`outbox_events`** | W | W | RWD | W |
| **`dead_letter_jobs`** | R | — | W | W |

Whenever two rows are locked, services **always lock `jobs` before `job_runs`** to prevent deadlocks.

### Life of one run

1. **Create job (`api`)**: inserts a blueprint into `jobs`.
2. **Trigger (`api` manual or `schedular` due tick)**: **one atomic transaction** inserts `job_runs` (`QUEUED`, snapshot copied from `jobs`) and `outbox_events` (`PENDING`, `available_at = NOW()`).
3. **Pick up (`worker` — `ReadDispatch`)**: claims the next due `JOB_DISPATCH` row with `FOR UPDATE SKIP LOCKED`, marks it `INFLIGHT` with `locked_by = worker_id` and a 30s `locked_until` visibility timeout.
4. **Claim & execute (`worker` — `HandleDispatch`)**: locks `jobs` → `job_runs`, flips to `RUNNING`, increments `attempt_count` and `fencing_token`, sets `lease_expires_at`, runs the handler while heartbeating and checking for `CANCEL_REQUESTED`.
5. **Finish (`worker`, or `watcher` if crashed)**:
   - Success → `SUCCEEDED`
   - Retry → `RETRY_WAIT` + delayed `outbox_events` row (`available_at = retry_at`)
   - Cancel → `CANCELLED` (`finished_at` and `cancelled_at` set, `retry_at` cleared)
   - Exhausted → `FAILED` + `OPEN` row in `dead_letter_jobs`
6. **Delete ticket (`worker` — `DeleteDispatch`)**: deletes the `outbox_events` row **only after** `HandleDispatch` returns `nil`.

---

## Quickstart

Fishstick reads exported environment variables (it does not auto-load `.env`). See [.env.example](.env.example) for all settings.

### 1. Start PostgreSQL & run migrations

```sh
docker compose -f .docker/docker-compose.yml up -d --wait postgres
export DATABASE_URL='postgres://postgres:postgres@localhost:5432/fishstick?sslmode=disable'
go run ./cmd/migrate
```

### 2. Start the services (separate terminals)

```sh
go run ./cmd/api
WORKER_ID=worker-1 go run ./cmd/worker
go run ./cmd/schedular
go run ./cmd/watcher
```

To scale out, start more workers with **unique `WORKER_ID` values** (e.g. `WORKER_ID=worker-2`) and/or extra schedulers (with unique `SCHEDULER_HEALTH_ADDRESS`, e.g. `:8083`).

### 3. Create & trigger a job

```sh
# Health check
curl -s http://localhost:8080/v1/health/db | jq .

# Create a manual job
curl -s -X POST http://localhost:8080/v1/job/create \
  -H 'Content-Type: application/json' \
  -d '{"name":"hello","event_type":"ping","schedule_type":"MANUAL","payload":{"msg":"hi"}}' | jq .

# Trigger a run (replace <job-id>)
curl -s -X POST 'http://localhost:8080/v1/job/trigger/<job-id>' \
  -H 'Idempotency-Key: first-run-001' | jq .
```

The API returns `202 QUEUED`, the worker picks it up from `outbox_events`, executes it to `SUCCEEDED`, and deletes the queue row.

### 4. Run tests

```sh
go build ./...
go vet ./...
TEST_DATABASE_URL="$DATABASE_URL" TEST_REQUIRE_DATABASE=true go test -race -count=1 ./...
```

---

## API routes

All 12 routes are indexed in [internal/router/routes.go](internal/router/routes.go) (full contract in [internal/router/README.md](internal/router/README.md)):

- **Health**: `GET /v1/health/db`
- **Jobs**: `POST /v1/job/create`, `GET /v1/job/get/:job_id`, `GET /v1/job/list`, `POST /v1/job/update/:job_id`, `POST /v1/job/trigger/:job_id`
- **Runs**: `GET /v1/list_runs`, `GET /v1/job/:job_id/runs`, `GET /v1/job/:job_id/run/:run_id`, `POST /v1/cancel_run/:run_id`
- **DLQ**: `GET /v1/dlq`, `GET /v1/dlq/:run_id`

Invalid UUID path parameters return a single `400 VALIDATION_ERROR` JSON object, and non-UTF-8 / oversized (>2,048 byte) `Idempotency-Key` headers return `400 VALIDATION_ERROR` before querying PostgreSQL.

---

## Key configuration

Full reference: [internal/config/README.md](internal/config/README.md).

- **API server**: `API_LISTEN_ADDRESS` (`:8080`), `API_READ_HEADER_TIMEOUT` (`5s`), `API_READ_TIMEOUT` (`10s`), `API_WRITE_TIMEOUT` (`10s`), `API_IDLE_TIMEOUT` (`60s`), `API_SHUTDOWN_GRACE` (`10s`).
- **For 100+ simultaneous scheduled jobs**: bump `SCHEDULER_BATCH_SIZE=500` (default `100`) and `SCHEDULER_INTERVAL=1s` (default `5s`), or run 2–3 scheduler replicas.
- **Worker sizing rule of thumb**: `workers ≈ target_rps × avg_handler_seconds` (plus headroom). Always assign a unique `WORKER_ID` per worker replica.
- **Database pools**: `DATABASE_MAX_OPEN_CONNS` defaults to `25` per process (overridable per service via `API_DATABASE_*`, `SCHEDULER_DATABASE_*`, `WATCHER_DATABASE_*`, `WORKER_DATABASE_*`).

---

## Benchmarks & measured numbers

Full details: [docs/e2e-results.md](docs/e2e-results.md). Actual throughput depends on handler duration, worker count, and PostgreSQL resources.

### Pure PostgreSQL queue *(2026-12-27 — local)*
1 API, 3 workers (`worker-1` `0s`, `worker-2` `100ms`, `worker-3` `100ms`), 2 schedulers, 1 watcher, PostgreSQL 16.

| Scenario | Measured |
| --- | ---: |
| 100 parallel triggers / 20 threads | `100/100` accepted (`202`) in `0.139 s` (`0` errors) |
| Trigger latency (100 burst) | `min 7.4 ms` · `p50 17.4 ms` · `p95 63.9 ms` · `max 77.6 ms` |
| 100-run drain to `SUCCEEDED` | `1.234 s` (`attempt = 1`, `fencing_token = 1`, `outbox_events = 0`) |
| Idempotency storm (20× same key/body) | `1 × 201`, `19 × 200` → `1` DB row |
| Idempotency storm (10× same key/conflict) | `1 × 201`, `9 × 409` → `1` DB row |
| 30×30 Update vs Trigger race | `10 × 200`, `20 × 409 JOB_BUSY`, `30/30` triggers `202`, `0` deadlocks |
| 10×10 Cancel race | `10 × 200`, `90 × 409`, `0` reverted runs |
| Expired `RUNNING` → retry → `SUCCEEDED` | `1.58 s` (`attempt = 2`, `fencing_token = 2`) |
| Expired `RUNNING` (max attempts) → DLQ | `3.91 s` (`OPEN` entry via `GET /v1/dlq/:run_id`) |
| Expired `CANCEL_REQUESTED` → `CANCELLED` | `5.14 s` (`0` retries, `0` DLQ) |
| Valid job behind poison-pill row | `0.39 s` to `SUCCEEDED` (no head-of-line blocking) |

### Historical pre-migration reference *(`docs/e2e-results.md`)*
3 schedulers, 9 workers, 50 ms stub handler (prior to the pure PostgreSQL queue migration).

| Scenario | Measured |
| --- | ---: |
| Sustained end-to-end rate (60 s) | `100 jobs/s` (`5,999` offered, `0%` failures) |
| Peak accepted trigger rate (10 s) | `1,995.8 req/s` (`0.96%` error rate) |
| Drain throughput at high rates | `143–160 jobs/s` *(9 workers ÷ 50 ms = 180 jobs/s ceiling)* |
| Trigger latency after `FOR SHARE` lock (2,000/s) | `p50 28.2 ms` · `p95 125 ms` *(down from `1.376 s` / `2.414 s`)* |

---

## Failure handling

| Failure | Behavior |
| --- | --- |
| **Worker crashes before claiming run** | `outbox_events` row stays `INFLIGHT` until its 30s `locked_until` expires, then another worker reclaims it. |
| **Worker crashes mid-run (`RUNNING`)** | `lease_expires_at` expires; `cmd/watcher` retries (with delayed `outbox_events` row) or writes `FAILED` + `OPEN` DLQ. |
| **Frozen worker wakes up late** | Rejected by `worker_id` + `fencing_token` checks; cannot overwrite the new owner. |
| **Watcher dies** | Normal jobs keep running; expired-lease recovery pauses until restart (safe to run multiple watchers). |
| **Scheduler dies** | Manual triggers and queued runs keep working; new `ONCE`/`CRON` ticks wait until restart (safe to run multiple schedulers). |
| **API graceful shutdown (`SIGTERM`)** | Returns `503` to new requests and drains in-flight DB transactions up to `API_SHUTDOWN_GRACE`. |
| **API hard crash (`kill -9`)** | Uncommitted transactions roll back in Postgres; committed runs keep executing. |
| **PostgreSQL unavailable** | Everything pauses (`503 DATABASE_UNAVAILABLE` on `/v1/health/db`; workers back off up to `10s`) and resumes when Postgres returns. |

---

## Why this architecture is good — and when it breaks

### Why it's great
- **One moving part for state**: PostgreSQL is the database, scheduler lock, queue, and DLQ. Zero dual-write bugs between Postgres and an external broker.
- **Simple operations & debugging**: every run, queue row, lease, and dead letter can be inspected with a single `psql` query.
- **Safe horizontal scaling**: `FOR UPDATE SKIP LOCKED`, job-before-run lock ordering, idempotency keys, and `fencing_token` let you run multiple APIs, schedulers, workers, and watchers safely.
- **Easily handles 100+ jobs/s** and 100+ simultaneous scheduled jobs with minimal tuning.

### When it breaks (and what to do next)
1. **High sustained queue churn (~1,000–3,000+ completed jobs/s)**: each job performs multiple writes (insert run + queue row, claim, heartbeat, finish, delete). At that scale, Postgres NVMe IOPS and MVCC/vacuum overhead become the bottleneck.
   - *First step:* tune `autovacuum` on `outbox_events` and batch worker claims (`outbox_events_dispatch_ready_idx` partial index is already added in migration `00006`).
   - *Next step (beyond ~3k–5k jobs/s):* move the hot dispatch queue to Redis Streams, NATS, or SQS while keeping `outbox_events` as the transactional source.
2. **Poison-pill queue rows**: `outbox_events` has no max-claim cap yet, so a corrupt dispatch row (if not matched to a valid `row.RunID`) could keep getting reclaimed after `locked_until` expires.
3. **Out-of-band deletions**: no reconciler scans for stranded `QUEUED`/`RETRY_WAIT` rows if someone manually deletes their `outbox_events` row.
4. **Idle polling**: workers poll every `50ms`–`1s` with jitter (no `LISTEN/NOTIFY`). Fine for small/medium fleets; dozens of mostly-idle workers will add unnecessary query load.
5. **No built-in auth or rate limiting**: run behind an API gateway or internal network.

---

## More documentation

- [internal/router/README.md](internal/router/README.md) — full HTTP API contract & error codes
- [internal/config/README.md](internal/config/README.md) — all environment variables & defaults
- [internal/database/README.md](internal/database/README.md) — pool sizing, timeouts, lock diagnostics
- [internal/database/sqlc/README.md](internal/database/sqlc/README.md) — SQLC queries & regeneration
- [docs/INDEX.md](docs/INDEX.md) — complete file map for developers and agents
- [docs/INTERVIEW_GUIDE.md](docs/INTERVIEW_GUIDE.md) — 5-minute refresher, interview Q&A, bug stories, and tradeoffs
- [docs/API_GUIDE.md](docs/API_GUIDE.md) — 2-minute cheat sheet for all 12 `/v1` endpoints, curls, and error codes
- [docs/database-schema.md](docs/database-schema.md) — visual ER diagram, column list, ownership matrix, and indexes
- [docs/state-machines.md](docs/state-machines.md) — persisted states & transition owners
- [docs/cancellation.md](docs/cancellation.md) — cooperative cancellation protocol
- [docs/dlq-api.md](docs/dlq-api.md) — dead-letter queue endpoints
- [docs/e2e-results.md](docs/e2e-results.md) — full fleet & historical load results
- [.docker/README.md](.docker/README.md) — Docker Compose workflows
- [AGENTS.md](AGENTS.md) — contributor & testing conventions
