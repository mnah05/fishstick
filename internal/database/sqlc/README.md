# Database queries

SQL sources live in `queries/`. SQLC reads `../migrations/` as its schema;
those migration files are the source of truth for database changes. Apply them
with the goose CLI:
`goose -dir internal/database/migrations postgres "$DATABASE_URL" up`.
SQLC generation does not change the database.

## Generate Go code

From the project root, using sqlc v1.31.1:

```sh
sqlc generate -f internal/database/sqlc/sqlc.yaml
sqlc vet -f internal/database/sqlc/sqlc.yaml
```

Alternatively, `go generate ./internal/database/sqlc` regenerates the code.
Edit SQL sources and configuration, not generated Go files.

| Query source | Queries |
| --- | --- |
| `health.sql` | Database health check (`SELECT 1`) |
| `jobs.sql` | Create, update, and load a job with a row lock |
| `jobs_list.sql` | Fetch jobs, creation idempotency, busy-run check, paginated listing with nullable latest-run fields |
| `job_runs.sql` | Run lookup/listing, expired-lease candidate scans, claim and lease fencing, heartbeat, success/failure/retry/cancel transitions, manual run snapshots with dispatch events |
| `outbox.sql` | Relay claims, publish completion/release, retry dispatch, dead-letter insertion and reads |
| `scheduler.sql` | Lock due jobs, isolate each occurrence with savepoints, insert one queued scheduled run with retry snapshots and its pending dispatch event, advance `next_run_at` |

The package uses `database/sql` and application-generated UUIDv7 IDs. Nullable
JSONB uses `sql.Null[[]byte]`; check `Valid` before decoding `V`. API handlers map
database models into JSON response types rather than exposing SQL null wrappers.

## Manual-trigger transaction

The API calls `db.BeginTx` with read-committed isolation, then
`queries.WithTx(tx)`. `ManualJobRunWithOutbox` uses one SQL statement to take a
`FOR SHARE` snapshot of the job, insert a queued run, and insert its
`{"run_id":"..."}` dispatch event. The unique manual-trigger index suppresses
duplicate keys. On conflict, the API looks up and returns the existing run when
the request hash matches.

The caller commits after the statement or rolls back on failure. Concurrent
triggers share the job lock; job updates still take `FOR UPDATE` and wait for
trigger transactions.

The relay owns outbox publishing; the worker owns claims and handler outcomes;
the watcher owns proactive recovery of expired `RUNNING` leases. See [database
setup](../README.md), [relay](../../../cmd/relay/README.md), [worker](../../../cmd/worker/README.md), [watcher](../../../cmd/watcher/README.md), and [HTTP API](../../api/README.md).

Process transactions use `database.BeginQueries`, which returns SQLC bound
directly to the new `sql.Tx`. Worker claims and watcher recovery use
`database.LockJobRunForUpdate` to enforce job-before-run locking.

## Job-update transaction

Updates also bind queries with `WithTx` and lock the job with `GetJobForUpdate`.
`JobHasBusyRun` blocks `RUNNING` and `CANCEL_REQUESTED` executions **only while the
row’s `lease_expires_at` is still in the future**. A missing or expired lease is
treated as not busy so operators can recover stuck work. Claim, watcher recovery,
and this check share that rule; workers set `lease_expires_at`
when claiming (see `ClaimRunToRunning`). An expired `RUNNING` lease can be
reclaimed with a new fencing token when a worker is already handling a delivery,
or proactively moved to retry/dead-letter by `cmd/watcher`. Validation,
`UpdateJob`, and the final `GetJob` run before commit; errors roll back the
transaction. Updates use `FOR UPDATE`, which conflicts with manual triggers'
shared lock. Worker claims keep job-before-run lock ordering.
