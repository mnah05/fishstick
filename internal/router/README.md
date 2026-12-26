# HTTP API

The API command (`cmd/api/main.go`) constructs `router.Deps{DB, TxTimeout}`
and calls `router.New` (or `router.NewTest` in tests) in `router.go`.
`routes.go` is the single index mapping all 12 `/v1` routes to
`internal/handler/{health,job,run,dlq}.go`. Production requests use metadata
logging and a 10M body limit. Request and response bodies are excluded from
logs. There is no authentication.

Create, update and cancellation accept one JSON value with optional trailing
whitespace. Cancellation also accepts an empty body. PostgreSQL text values
and JSON payloads cannot contain NUL. New idempotency keys and event types
are limited to 2,048 bytes after trimming and must be valid UTF-8 (invalid
UTF-8 `Idempotency-Key` headers return `400 VALIDATION_ERROR` before any
database query). Invalid UUID path parameters return a single
`400 VALIDATION_ERROR` JSON body. Existing keys remain replayable.

See [state-machines.md](../../docs/state-machines.md) for persisted state
values and transition owners.

## Routes

| Method | Path | Success response |
| --- | --- | --- |
| GET | `/v1/health/db` | `200` with database health |
| GET | `/v1/list_runs` | `200` with a filtered page of runs (all jobs) |
| POST | `/v1/job/create` | `201` with job; `200` for idempotent replay |
| GET | `/v1/job/get/:job_id` | `200` with job, latest run, and status counts |
| GET | `/v1/job/list` | `200` with a page of jobs |
| GET | `/v1/job/:job_id/runs` | `200` with a page of runs for that job |
| GET | `/v1/job/:job_id/run/:run_id` | `200` with one run (404 if wrong job or missing) |
| POST | `/v1/cancel_run/:run_id` | `200` immediate cancel or idempotent; `202` cancel requested while running |
| POST | `/v1/job/update/:job_id` | `200` with updated job |
| POST | `/v1/job/trigger/:job_id` | `202` with new or existing run |
| GET | `/v1/dlq` | `200` with filtered, paginated dead-letter entries |
| GET | `/v1/dlq/:run_id` | `200` with one dead-letter entry (404 if missing) |

The scheduler, worker, and lease watcher are separate processes.

## Create a job

Send a JSON object containing `name`, `event_type`, and `schedule_type`.
`payload` defaults to `{}`. Optional settings are `scheduled_at`,
`cron_expression`, `timezone`, `max_attempts`, `retry_delay_seconds`, and
`timeout_seconds`.

| Schedule | Validation and stored next run |
| --- | --- |
| `MANUAL` | No scheduled timestamp or cron expression; `next_run_at` is null |
| `ONCE` | Future `scheduled_at` required; no cron expression; next run equals that timestamp. After the scheduler fires it, `next_run_at` is null until a later update supplies a new future `scheduled_at`. |
| `CRON` | Cron expression required; no scheduled timestamp; next run is computed in the selected timezone |

Cron accepts five-field expressions and descriptors supported by `robfig/cron`. New `@every` intervals must be positive.
Timezone defaults to `UTC` and must be a valid IANA location. Retry/timeout
defaults are 3 attempts, 30 seconds of retry delay, and 120 seconds of timeout.
Attempts and timeout must be positive; retry delay may be zero.

The optional `Idempotency-Key` header is trimmed and stored on the job. Reusing
it with the same decoded request hash returns the existing job; a different hash
returns `409 IDEMPOTENCY_KEY_REUSED`. The key is global across job creation.
Validation runs before replay lookup, so a repeated ONCE request whose timestamp
is now in the past fails validation. Hashing occurs before applying storage
defaults; omitted values and explicit defaults need not produce the same hash.

Creation stores a definition only. It does not create a run or dispatch event.

## Read and list jobs

Get returns the job fields plus `latest_run` (null if absent) and `run_counts`
(a map of status to count). Jobs have no stored status field; run status is
available through the latest-run summary.

List accepts `schedule_type`, `event_type`, `limit` (default 50, maximum 100), and
`cursor` (a UUID). Results use descending job IDs; pass `next_cursor` into the
next request. The response has `data` and, when more results exist, `next_cursor`.
Each item includes the job and a brief latest-run ID/status when available.

Jobs without runs are included and omit `latest_run`. The query joins the latest
run by ID and SQLC maps the outer-joined ID and status to nullable Go fields.

## List and get runs

`GET /v1/list_runs` returns pages of **all** runs (newest run `id` first), with the
same `limit` and `cursor` pagination as `/v1/job/list`. Optional filters (all query
string):

- `job_id` — restrict to one job (UUID).
- `status` — exact match; must be one of `QUEUED`, `RUNNING`, `RETRY_WAIT`, `CANCEL_REQUESTED`, `SUCCEEDED`, `FAILED`, `CANCELLED`.
- `trigger_source` — `MANUAL` or `SCHEDULED`.
- `event_type` — matches `event_type_snapshot` on the run (exact string).

The response shape is the same as job-scoped run listing: `data` (array of run objects) and optional `next_cursor`.

`GET /v1/job/:job_id/runs` returns pages of runs for that job only, newest first
(order by run `id` descending). It uses the same `limit` (default 50, max 100)
and `cursor` (run id) query parameters as job list.

`GET /v1/job/:job_id/run/:run_id` returns a single run. The composite `(job_id,
run_id)` must match; otherwise the API responds `404 NOT_FOUND` (no existence leak
across jobs).

## Cancel a run

`POST /v1/cancel_run/:run_id` cancels execution by **run id** only (no `job_id` in the path).

Optional JSON body:

```json
{ "reason": "user requested stop" }
```

An empty body is allowed.

The run service uses a transaction, locks the run with `SELECT ... FOR UPDATE`, then:

| Current status | Effect | HTTP |
| --- | --- | --- |
| `QUEUED`, `RETRY_WAIT` | Set `CANCELLED`, `cancel_requested_at`, `cancelled_at`, optional `cancel_reason` | `200` |
| `RUNNING` | Set `CANCEL_REQUESTED`, `cancel_requested_at`, optional `cancel_reason` (worker should observe and finish) | `202` |
| `CANCEL_REQUESTED` | No row change (idempotent) | `200` |
| `SUCCEEDED`, `FAILED`, `CANCELLED` | Refuse | `409` with code `RUN_ALREADY_TERMINAL` |
| Any other status | Refuse | `409` with code `RUN_NOT_CANCELLABLE` |

The run row is locked with `FOR UPDATE` before the status switch, so the conditional update always sees the same status the switch did.

DLQ list/get are available at `GET /v1/dlq` and `GET /v1/dlq/:run_id`.

## Update a job

Send a JSON object with any subset of the create fields. Omitted fields keep
their values. `scheduled_at: null` explicitly clears that timestamp; schedule
type changes also clear incompatible fields. Validation runs on the merged job
and recomputes `next_run_at` except for metadata edits on exhausted ONCE jobs.
Those edits leave the historical timestamp and null next run intact. Existing run snapshots are not updated.

Updates start a read-committed transaction and acquire the job row with
`GetJobForUpdate`. The busy check, merged-field validation, update, and response
row read all use transaction-bound queries. The service commits before returning
success; any failure rolls back the transaction.

Only `RUNNING` and `CANCEL_REQUESTED` runs block updates with `409 JOB_BUSY`, and
only while the run's `lease_expires_at` is after `CURRENT_TIMESTAMP`. A missing
or expired lease does not count as busy, so legacy rows and stuck claims do not
block edits forever. Queued, retry-waiting, and terminal runs allow changes while
keeping their existing snapshots. Concurrent partial updates read the latest committed
job after acquiring its lock, preventing one update from overwriting an
unrelated field changed by another. Triggers use the same lock, so a new run
snapshots one consistent job version.

Worker-style claims use **`ClaimRunToRunning`** in the same transaction as
`GetJobForRunUpdate`: set the lease and worker owner, then lock the run. The
claim allows `QUEUED`, due `RETRY_WAIT`, and `RUNNING` only when its old lease
expired. Each claim increments the fencing token so a stale handler cannot
complete after a reclaim. Keeping the job row lock through the state change
serializes updates and claims.

## Trigger a manual run

Send no body and supply a nonblank `Idempotency-Key`. The route accepts any
existing job, including ONCE and CRON definitions, and leaves automatic schedule
fields unchanged. Overlapping manual executions are allowed.

The [handler](../handler/job.go) and [job service](../service/job.go) perform these steps.

1. Validate the job UUID, header, and absence of a body.
2. Begin a read-committed transaction and bind queries with `WithTx`.
3. Allocate UUIDv7 IDs and encode the dispatch message.
4. Call `ManualJobRunWithOutbox`. One SQL statement takes a `FOR SHARE` snapshot
   of the job, inserts a `QUEUED` run with zero attempts and
   `scheduled_for = NOW()`, and inserts its `PENDING`, `JOB_DISPATCH` event. The
   statement copies event type, payload, timeout, retry delay, and maximum
   attempts from the job, and uses the idempotency unique index to suppress
   duplicate inserts.
5. On conflict, look up the existing run. Return it when the request hash
   matches; return `409 IDEMPOTENCY_KEY_REUSED` otherwise.
6. Commit, then return `202` with the run. An error before commit rolls back both
   inserts. Concurrent triggers share the job lock; updates still use
   `GetJobForUpdate` and wait for trigger transactions.

The unique index on the job/key pair provides database-level duplicate protection.
Keys are scoped to each job. Because no request body is accepted, the hash is
computed from an empty object; a changed job definition does not change the
meaning of an already-used key. Replay returns the stored run's current state.

Run JSON includes IDs, status, attempts, execution snapshots as `event_type` and
`payload`, timeout, worker information, timestamps, errors, and result. Nullable
fields become JSON null. Internal idempotency fields and the fencing token are
not exposed. `deadline_at`, `exit_code`, and `retry_of_run_id` are reserved:
current transitions never write them, so they return null. `202` means the run
and event are persisted, not that execution has started. The worker then
claims and executes the snapshot.

## Health and errors

Health executes `SELECT 1` with a three-second timeout and sends
`Cache-Control: no-store`. Success is `{"status":"ok","database":"connected"}`;
a query failure or unexpected result returns `503 DATABASE_UNAVAILABLE`.

Handler errors use `{"error":{"code":"...","message":"..."}}`, with optional
`details.fields` for field validation errors. Echo-generated routing or panic
errors may use Echo's own format.

| HTTP status | Code | Meaning |
| --- | --- | --- |
| 400 | `VALIDATION_ERROR` | Invalid fields, UUID, pagination, trigger header, or body |
| 404 | `NOT_FOUND` | Unknown job or run |
| 409 | `JOB_BUSY` | A RUNNING or CANCEL_REQUESTED run blocks the update |
| 409 | `RUN_ALREADY_TERMINAL` | Cancel requested for a finished run |
| 409 | `RUN_NOT_CANCELLABLE` | Run is not in a cancellable state |
| 409 | `IDEMPOTENCY_KEY_REUSED` | Stored request hash differs |
| 500 | `INTERNAL_ERROR` | Database or internal operation failed |
| 503 | `DATABASE_UNAVAILABLE` | Health check failed |

## Verification

```sh
go test ./...
TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/fishstick?sslmode=disable' \
  go test ./test/api ./test/database -count=1
```

The API integration tests create and remove isolated schemas. They test trigger
replay and rollback, nullable latest runs with pagination, update eligibility
for every run state, unchanged snapshots, commit failure rollback, concurrent
partial updates and triggers, and the worker-claim locking protocol. See [database test setup](../database/README.md#integration-tests).

## Measured performance / capacity

Actual throughput depends on handler duration, worker count, and PostgreSQL
resources. See [docs/e2e-results.md](../../docs/e2e-results.md) for full details.

### Pure PostgreSQL queue (2026-12-27 local fleet: 1 API, 3 workers, 2 schedulers, 1 watcher)

- **100 parallel triggers / 20 threads**: `100/100` accepted (`202`) in `0.139s` (`p50=17.4ms`, `p95=63.9ms`, `max=77.6ms`), drained to `100/100 SUCCEEDED` in `1.234s`, `0` errors, `0` duplicates (`attempt=1`, `fencing_token=1`), `outbox_events=0`.
- **30 concurrent triggers / 10 threads**: `30/30` accepted (`202`) in `0.11s`.
- **Watcher recovery**: expired `RUNNING` → retry `SUCCEEDED` in `1.58s`; exhausted → `FAILED` + `OPEN` DLQ in `3.91s`; expired `CANCEL_REQUESTED` → `CANCELLED` in `5.14s`.

### Historical pre-migration reference (`docs/e2e-results.md`, 9 workers, 50ms stub delay)

- Sustained `100 jobs/s` for `60s` (`5,999` offered, `0%` failures).
- Accepted up to `1,996 triggers/s` (`0.96%` error rate); trigger contention `p50=28.2ms` / `p95=125ms` after the `FOR SHARE` snapshot lock.
