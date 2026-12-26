# Application state machines

This document records the states and transitions currently represented by
Fishstick. The migrations are authoritative for persisted values. API behavior
flows through `internal/handler` and `internal/service`. The scheduler in `cmd/schedular` creates
due occurrences; `cmd/worker` owns run claims and handler outcomes; and
`cmd/watcher` recovers expired worker leases.

## Job definitions

Jobs do not have a lifecycle status. Their schedule is a tagged configuration
constrained by the database and API:

| `schedule_type` | Required fields | Fields that must be absent | `next_run_at` |
| --- | --- | --- | --- |
| `MANUAL` | — | `scheduled_at`, `cron_expression` | null |
| `ONCE` | `scheduled_at` | `cron_expression` | the one-time timestamp, or null after the scheduler consumes it |
| `CRON` | nonblank `cron_expression` | `scheduled_at` | next cron occurrence |

Migration `00002_require_scheduled_next_run.sql` required `next_run_at` for
`ONCE` and `CRON`. Migration `00003_allow_exhausted_once_schedule.sql` allows
null `next_run_at` on `ONCE` only. That null means the one-time occurrence has
been created and the job will not be selected again. `CRON` still requires
`next_run_at`. `MANUAL` requires it to remain null.

Create and update validate through `internal/model/job/schedule.go` and
`internal/schedule`. Editing unrelated fields of an exhausted `ONCE` job
preserves the null `next_run_at`. Explicit rescheduling requires a future
timestamp.

## Scheduler occurrence

`cmd/schedular` polls `next_run_at <= now`. Each poll locks a batch with
`FOR UPDATE SKIP LOCKED`, then for each locked job, in a savepoint:

| Schedule | Run written | `next_run_at` after commit |
| --- | --- | --- |
| `ONCE` | one `QUEUED` run, `trigger_source = SCHEDULED`, `scheduled_for` equal to the due `next_run_at` | null (exhausted) |
| `CRON` | same run shape | the next tick strictly after poll time, in the job timezone |
| anything else, or a cron/timezone the shared parser rejects | no run and no outbox row | unchanged; the job stays due |

The same transaction inserts one `PENDING` `JOB_DISPATCH` outbox row whose
message is `{"run_id":"<persisted run id>"}`. A unique `(job_id, scheduled_for)`
index for `SCHEDULED` runs, plus the outbox existence check, makes a retried
occurrence idempotent. A failed savepoint does not undo other jobs in the
batch. No scheduler state is stored on the job beyond `next_run_at`.

See [scheduler settings](../internal/config/README.md#scheduler-and-watcher)
for batch size, polling interval and health checks.

## Job and trigger idempotency

Create keys are global. Trigger keys are scoped to a job. Both pair the key
with a request hash:

| Existing key | Matching hash | Different hash |
| --- | --- | --- |
| No | Create resource | — |
| Yes | Return existing resource | `409 IDEMPOTENCY_KEY_REUSED` |

For manual triggers, creating the queued run and pending outbox event is one
database transaction. The unique indexes are the final guard against duplicate
keys when requests race.

## Run lifecycle

Persisted run statuses are constrained by the current migration. Manual
trigger and the scheduler both create `QUEUED`. `trigger_source = 'SCHEDULED'`
marks scheduler origin; run status `SCHEDULED` was removed because it had no
writer.

| From | To | Current owner / condition |
| --- | --- | --- |
| `QUEUED`, due `RETRY_WAIT` | `RUNNING` | `cmd/worker`, after locking the job row |
| expired `RUNNING` | `RUNNING` with a new fencing token | `cmd/worker` when a dispatch is already being handled |
| expired `RUNNING` below max attempts | `RETRY_WAIT` + delayed dispatch | `cmd/watcher`, same transaction |
| expired `RUNNING` at max attempts | `FAILED` + `OPEN` DLQ entry | `cmd/watcher`, or `cmd/worker` when the final delivery returns, same transaction |
| `QUEUED`, `RETRY_WAIT` | `CANCELLED` | `cmd/api` cancel endpoint |
| `RUNNING` | `CANCEL_REQUESTED` | Implemented by cancel API |
| `RUNNING` | `SUCCEEDED`, `FAILED`, `RETRY_WAIT` | `cmd/worker` completion queries |
| `CANCEL_REQUESTED` | `CANCELLED` | `cmd/worker` cooperative completion |
| expired `CANCEL_REQUESTED` | `CANCELLED` | `cmd/worker` lease recovery |
| failed `RUNNING` below max attempts | `RETRY_WAIT` + delayed dispatch | `cmd/worker`, same transaction |
| exhausted handler failure | `FAILED` + `OPEN` DLQ entry | `cmd/worker`, same transaction |

`SUCCEEDED`, `FAILED`, and `CANCELLED` are terminal. Re-cancelling
`CANCEL_REQUESTED` is idempotent. Cancelling a terminal run returns conflict.
The API classification lives in `internal/service/status.go`; `CancelRun` in
`internal/database/sqlc/queries/job_runs.sql` applies the corresponding update
to pre-run and `RUNNING` states. A drift test keeps that map and the
`CancelRun` guard in sync. Worker completions require the current worker
ID and fencing token, so stale workers cannot overwrite a later claim.

A `QUEUED` or `RETRY_WAIT` run advances only when a dispatch message reaches
the worker. The worker drops an undecodable message without changing run state,
and no process sweeps stale `QUEUED` or `RETRY_WAIT` rows. A lost or corrupt
dispatch therefore has no in-repo recovery owner; operators must re-trigger or
inspect the outbox.

### Lease watcher

`cmd/watcher` polls `RUNNING` rows whose `lease_expires_at` is NULL or due.
For each candidate it starts a transaction, locks the job before the run (the
worker claim lock order), and rechecks eligibility in the conditional update.
Attempts remaining move to `RETRY_WAIT`, set `retry_at` from the run's
snapshotted retry delay, clear the prior worker and lease, and insert the delayed
`JOB_DISPATCH` outbox row. Exhausted attempts move to `FAILED`, clear the worker
and lease, and insert the `OPEN` DLQ row. State and side effect commit together.
Expired `CANCEL_REQUESTED` runs remain owned by worker cancellation recovery.

The watcher does not increment attempts: the worker increments
`attempt_count` when it claims the next execution. Conditional state updates
ensure a heartbeat, completion, or competing watcher that wins the row lock
prevents duplicate recovery. A stale handler cannot complete because its run
has left `RUNNING`; a subsequent claim also advances the fencing token.

### Reserved and observational columns

These run columns are not part of a live transition:

| Column | Current use |
| --- | --- |
| `deadline_at` | No writer. Execution timeout comes from `timeout_seconds`; the API returns `deadline_at` as null. |
| `heartbeat_at` | Written on claim and each heartbeat and exposed by the API, but not read by any liveness decision. Leases decide liveness. |
| `exit_code` | No writer. Failure paths record `last_error`; success records `result`. |
| `retry_of_run_id` | No writer. Run-level retry linkage is deferred. |
| `dead_letter_jobs.retry_run_id`, `resolved_at` | No writer. Manual DLQ resolution is deferred. |

## Job update versus run claim

This is a coordination gate rather than a job status. Both job update and the
documented worker claim protocol lock the same job row. A lease is active only
when `lease_expires_at > now()`; a missing or past lease is expired. After that
lock, an update returns `JOB_BUSY` when a `RUNNING` or `CANCEL_REQUESTED` run
has an active lease; otherwise it may save the job definition. The claim query
must keep the lock through its run status change. This serializes job snapshots
and edits. The worker uses this protocol before claiming. Claim, watcher
recovery, and this busy check share the same lease rule.

## Outbox queue (`outbox_events`)

Fishstick uses `outbox_events` directly as its PostgreSQL job queue. Producers
enqueue `PENDING` `JOB_DISPATCH` rows atomically in the same transaction as the
run state change:

- Manual triggers insert the run and dispatch row together via
  `ManualJobRunWithOutbox`.
- `cmd/schedular` inserts the scheduled run (`CreateScheduledRun`) and its
  dispatch row (`CreateScheduledDispatchOutbox`) in the same savepoint.
- `cmd/worker` retry finalization and `cmd/watcher` expired-run recovery insert
  a delayed dispatch row (`InsertRetryDispatch`, `available_at = retry_at`) in
  the same transaction that moves the run to `RETRY_WAIT`.

`cmd/worker` polls `outbox_events` using `ClaimNextDispatch`
(`FOR UPDATE SKIP LOCKED`), transitioning a due `JOB_DISPATCH` row to `INFLIGHT`
with `locked_by = workerID` and a 30-second visibility timeout (`locked_until`).
The worker executes `HandleDispatch` and deletes the row (`DeleteOutboxEvent`)
only after `HandleDispatch` returns without error. If a worker crashes or fails
mid-flight, the row stays `INFLIGHT` until `locked_until` expires and another
worker reclaims it (protected by `fencing_token`).

The schema also allows `PUBLISHED`, though the pure PostgreSQL queue deletes
handled dispatch rows rather than marking them published. There is no terminal
failure state for queue rows: `publish_attempts` has no ceiling and there is no
queue-level dead-letter equivalent.


## Dead-letter resolution

The schema in `00001_initial_schema.sql` allows `OPEN`, `RETRIED`, and
`RESOLVED`. `cmd/worker` writes `OPEN` when handler attempts are exhausted;
`cmd/watcher` writes `OPEN` when an expired lease has exhausted attempts. The
API exposes list/get. `OPEN -> RETRIED` and `OPEN ->
RESOLVED` remain unwritten because manual resolution is deferred.

## Request and process control

- A `scheduled_at` patch value is **omitted** (leave unchanged), **null**
  (clear), or a **timestamp** (set). This is field-presence state, not a
  persisted job lifecycle.
- A transactional handler follows **begin → commit** or **begin → rollback**.
  Deferred rollback covers early returns; trigger and cancellation also have
  explicit read-only/idempotent branches.
- The API process moves **serving → draining** on SIGINT/SIGTERM. Draining
  rejects new requests while in-flight handlers finish within the grace period.
- The scheduler process moves **polling → stopped** on SIGINT/SIGTERM. The
  in-flight poll uses the cancelled context, then the health server shuts down
  within `SCHEDULER_SHUTDOWN_GRACE`. A failed health listener also stops the
  process. There is no separate scheduler lifecycle row.

