# Codebase Index

Quick map for developers and AI agents. Start here before searching the repo.

## Entry points (`cmd/`)

| File | What it does |
| --- | --- |
| `cmd/api/main.go` | Loads `APIConfig` + DB config, connects Postgres, runs startup `SELECT 1`, calls `router.New(router.Deps{...})`, starts & gracefully drains `http.Server`. |
| `cmd/schedular/main.go` | Polls due `ONCE`/`CRON` jobs (`SCHEDULER_INTERVAL`, `SCHEDULER_BATCH_SIZE`), serves health on `:8081`. *(Directory is intentionally spelled `schedular`.)* |
| `cmd/worker/main.go` | Starts `worker.Service.Run(ctx)` polling `outbox_events` and executing handlers with unique `WORKER_ID`. |
| `cmd/watcher/main.go` | Polls expired `RUNNING` and `CANCEL_REQUESTED` leases, serves health on `:8082`. |
| `cmd/migrate/main.go` | Applies embedded Goose migrations (`00001`–`00006`) and exits. |

## API request flow

```text
cmd/api/main.go
  └─ internal/router/router.go     (Deps, Echo, middleware, builds layers)
       └─ internal/router/routes.go (index of all 12 /v1 routes → handlers)
            └─ internal/handler/<feature>.go
                 └─ internal/service/<feature>.go
                      └─ internal/repository/<feature>.go
                           └─ internal/database/sqlc/
```

## Shared packages (`internal/`)

| Path | What it does |
| --- | --- |
| `internal/config/config.go` | Koanf env config structs: `Config` (DB + pool limits), `APIConfig` (`API_*`), `SchedulerConfig`, `WatcherConfig`, `WorkerConfig`. |
| `internal/router/router.go` | Defines `Deps{DB, TxTimeout}`, `New(deps)`, `NewTest(deps)`, Echo setup, JSON serializer, and middleware install. |
| `internal/router/routes.go` | Single index mapping all 12 `/v1` routes to `internal/handler/{health,job,run,dlq}.go`. |
| `internal/middleware/echo.go` | Recover, CORS, metadata RequestLogger (no bodies), RequestID, Secure, 10M BodyLimit, request DB deadline. |
| `internal/handler/{handle,errors,handlers}.go` | Shared decode/validate/render helpers (`pathUUID` returns error without writing), error envelope mapping, `Handlers` bundle. |
| `internal/handler/{health,job,run,dlq}.go` | HTTP handlers for each feature. |
| `internal/model/{job,run,dlq,execution,page}/` | Domain structs, DTOs, schedule rules (`ONCE`/`CRON`/`MANUAL`), cursor parsing (`page.Parse`). |
| `internal/model/validation/{text,validate}.go` | Shared validation: UTF-8 + NUL checks (`validation.Text`), struct field validation. |
| `internal/service/{services,job,run,dlq,health,status,db}.go` | Business logic, idempotency, locking, transactions, status rules. |
| `internal/service/scheduler/scheduler.go` | Claims due jobs (`FOR UPDATE SKIP LOCKED`), inserts `QUEUED` run + `outbox_events` atomically per savepoint. |
| `internal/service/worker/{worker,claim,finish}.go` | Pure Postgres queue loop (`claimDispatch` → `HandleDispatch` → `deleteDispatch`), lease heartbeats, fencing, retries, DLQ. |
| `internal/service/watcher/watcher.go` | Recovers expired `RUNNING` (retry + delayed `outbox_events`, or `FAILED` + DLQ) and `CANCEL_REQUESTED` (`CANCELLED`). |
| `internal/repository/{repositories,job,run,dlq,health,pgerrors,values}.go` | Pool-backed and tx-bound SQLC wrappers. |
| `internal/repository/scheduler/scheduler.go` | Scheduler queries (`GetScheduledRunID`, `CreateScheduledDispatchOutbox`, savepoints). |
| `internal/repository/execution/execution.go` | Shared execution repo for worker & watcher (`ReadDispatch`, `DeleteDispatch`, `InsertRetryDispatch`, `ListExpiredRunIDs`). |
| `internal/database/postgres.go` | `pgx` pool setup, server-side timeouts, lock/deadlock error logging. |
| `internal/database/queries_tx.go` | `BeginQueries` and `LockJobRunForUpdate` (always locks `jobs` before `job_runs`). |
| `internal/database/dispatch.go` | `Dispatch`, `ReadDispatch(ctx, tx, workerID)` (reads `row.RunID` directly), `DeleteDispatch` on `outbox_events`. |
| `internal/database/migrations/` | Goose SQL migrations (`00001`–`00006`). Source of truth for SQLC. |
| `internal/database/sqlc/queries/` | Source SQL queries (`health`, `jobs`, `jobs_list`, `job_runs`, `outbox`, `scheduler`). Edit here, then run `sqlc generate`. |
| `internal/messaging/dispatch.go` | `EncodeDispatch` / `DecodeDispatch` for `{"run_id": "..."}` JSONB payload. |
| `internal/process/poller.go` | Fixed-interval polling loop helper used by `schedular` and `watcher`. |
| `internal/runstatus/status.go` | Authoritative run status constants and predicates. |
| `internal/schedule/cron.go` | Cron parsing and next-tick calculation (`robfig/cron`). |
| `internal/instanceid/instanceid.go` | Process instance ID helper. |

## Tests (`test/`)

| Path | Coverage |
| --- | --- |
| `test/api/` | HTTP routing, validation, idempotency, rollback, DLQ, and `regression_test.go` (invalid UUID single JSON, non-UTF-8 & 2048-byte `Idempotency-Key`). |
| `test/config/` | DB, `API_*`, scheduler, watcher, and worker config defaults/overrides/validation. |
| `test/database/` | PostgreSQL session timeouts and lock-timeout integration tests. |
| `test/e2e/` | Cross-process E2E and sustained-rate tests (require `API_URL` and `E2E_DATABASE_URL`). |
| `test/runstatus/` | Run status registry and SQLC literal drift checks. |

## Documentation (`docs/` & READMEs)

- [README.md](../README.md) — overview, quickstart, benchmarks, failure modes, and tradeoffs
- [AGENTS.md](../AGENTS.md) — contributor & agent rules
- [docs/database-schema.md](database-schema.md) — visual ER diagram, columns, ownership matrix, indexes, migrations
- [docs/INTERVIEW_GUIDE.md](INTERVIEW_GUIDE.md) — 5-minute refresher, Q&A, bug stories, and tradeoffs
- [docs/API_GUIDE.md](API_GUIDE.md) — 2-minute cheat sheet for all 12 `/v1` endpoints, curls, and error codes
- [docs/state-machines.md](state-machines.md) — run states, `outbox_events` queue lifecycle, transition owners
- [docs/cancellation.md](cancellation.md) — cooperative cancellation protocol
- [docs/dlq-api.md](dlq-api.md) — dead-letter introspection endpoints
- [docs/e2e-results.md](e2e-results.md) — measured fleet and historical load results
- [internal/router/README.md](../internal/router/README.md) — HTTP API contract, error codes, capacity summary
- [internal/config/README.md](../internal/config/README.md) — env vars and defaults
- [internal/database/README.md](../internal/database/README.md) — pool sizing, timeouts, lock diagnostics
- [internal/database/sqlc/README.md](../internal/database/sqlc/README.md) — SQLC query generation guide
- [.docker/README.md](../.docker/README.md) — Docker Compose workflows
