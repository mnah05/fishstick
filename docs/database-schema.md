# Database schema & visualization

Fishstick stores jobs, run history, the dispatch queue, and dead letters in
four PostgreSQL tables managed by Goose migrations (`00001`–`00006`).

## Entity-relationship diagram

```mermaid
erDiagram
    jobs ||--o{ job_runs : "has many runs"
    job_runs ||--o{ outbox_events : "dispatched via"
    job_runs ||--o| dead_letter_jobs : "dead-lettered as"
    jobs ||--o{ dead_letter_jobs : "belongs to"

    jobs {
        uuid id PK
        text name
        text event_type
        jsonb payload
        text schedule_type "MANUAL | ONCE | CRON"
        timestamptz scheduled_at
        text cron_expression
        text timezone "default UTC"
        timestamptz next_run_at "scanned by cmd/schedular"
        int max_attempts "default 3"
        int retry_delay_seconds "default 30"
        int timeout_seconds "default 120"
        text create_idempotency_key UK
        text create_request_hash
        timestamptz created_at
        timestamptz updated_at
    }

    job_runs {
        uuid id PK
        uuid job_id FK
        uuid retry_of_run_id FK "reserved (nullable)"
        timestamptz scheduled_for
        text trigger_source "MANUAL | SCHEDULED"
        text trigger_idempotency_key
        text trigger_request_hash
        text event_type_snapshot
        jsonb payload_snapshot
        int timeout_seconds
        int retry_delay_seconds "added in 00005"
        text status "QUEUED | RUNNING | RETRY_WAIT | CANCEL_REQUESTED | SUCCEEDED | FAILED | CANCELLED"
        int attempt_count
        int max_attempts
        text worker_id
        bigint fencing_token
        timestamptz lease_expires_at
        timestamptz heartbeat_at
        timestamptz retry_at
        timestamptz deadline_at "reserved (nullable)"
        timestamptz started_at
        timestamptz last_attempt_started_at
        timestamptz finished_at
        timestamptz cancel_requested_at
        timestamptz cancelled_at
        text cancel_reason
        text last_error
        int exit_code "reserved (nullable)"
        jsonb result
        timestamptz created_at
        timestamptz updated_at
    }

    outbox_events {
        uuid id PK
        uuid run_id FK
        text event_kind "JOB_DISPATCH | JOB_CANCEL"
        jsonb message
        text status "PENDING | INFLIGHT | PUBLISHED"
        int publish_attempts
        timestamptz available_at "delayed retry time"
        text locked_by "worker_id"
        timestamptz locked_until "30s visibility timeout"
        timestamptz published_at
        text last_error
        timestamptz created_at
    }

    dead_letter_jobs {
        uuid run_id PK
        uuid job_id FK
        text failure_reason "MAX_ATTEMPTS_EXCEEDED"
        text last_error
        int attempt_count
        timestamptz failed_at
        text resolution_status "OPEN | RETRIED | RESOLVED"
        timestamptz resolved_at
        uuid retry_run_id FK
        jsonb raw_message
    }
```

## `job_runs` column reference

`job_runs` holds ~30 columns on one row so claims, heartbeats, completions, and API reads lock a single row with zero joins.

### 1. Identity & idempotency
- **`id`** — unique UUIDv7 for this run (also gives natural time-sorted pagination).
- **`job_id`** — which `jobs` definition this run came from.
- **`scheduled_for`** — when this run was supposed to fire (used to block duplicate scheduled runs).
- **`trigger_source`** — `MANUAL` or `SCHEDULED`.
- **`trigger_idempotency_key`** — caller's `Idempotency-Key` for manual triggers (`NULL` for scheduled).
- **`trigger_request_hash`** — hash of the trigger request so reusing a key with a different body returns `409`.

### 2. Snapshot *(frozen copy from `jobs` at trigger time)*
- **`event_type_snapshot`** — which worker handler to call (unaffected by later job edits).
- **`payload_snapshot`** — JSON input data passed to the handler.
- **`timeout_seconds`** — max execution time allowed for one attempt.
- **`retry_delay_seconds`** — delay before retrying after a failure or expired lease.

### 3. Execution, leasing & fencing
- **`status`** — `QUEUED`, `RUNNING`, `RETRY_WAIT`, `CANCEL_REQUESTED`, `SUCCEEDED`, `FAILED`, or `CANCELLED`.
- **`attempt_count`** — number of attempts started so far (incremented on each claim).
- **`max_attempts`** — stop retrying and insert into `dead_letter_jobs` once `attempt_count >= max_attempts`.
- **`worker_id`** — worker currently owning the lease (cleared when not running).
- **`fencing_token`** — monotonically increasing counter; rejects writes from stale workers whose lease expired.
- **`lease_expires_at`** — when the active lease expires without a heartbeat (scanned by `cmd/watcher`).
- **`heartbeat_at`** — last time the active worker checked in.

### 4. Timing & cancellation
- **`retry_at`** — when a `RETRY_WAIT` run becomes due again (copied into `outbox_events.available_at`).
- **`started_at`** — when the run first started executing.
- **`last_attempt_started_at`** — when the latest attempt started.
- **`finished_at`** — when the run reached a terminal state (`SUCCEEDED`, `FAILED`, or `CANCELLED`).
- **`cancel_requested_at`** — when `POST /v1/cancel_run/:run_id` was called.
- **`cancelled_at`** — when cancellation finalized.
- **`cancel_reason`** — optional human note passed with cancellation.

### 5. Outcome & audit
- **`last_error`** — error message from the most recent failure or expired lease.
- **`result`** — optional JSON output returned by the handler on success.
- **`created_at`** — when the row was inserted.
- **`updated_at`** — when the row was last modified.

### 6. Reserved *(currently always `NULL`)*
- **`retry_of_run_id`** — reserved if retries ever become separate linked rows instead of in-place attempts.
- **`deadline_at`** — reserved for a hard overall deadline across all retries.
- **`exit_code`** — reserved if handlers ever execute shell/subprocess commands.

## Which component owns each table

| Table | `cmd/api` | `cmd/schedular` | `cmd/worker` | `cmd/watcher` |
| --- | :---: | :---: | :---: | :---: |
| **`jobs`** | **RW** (create, update, get, list) | **RW** (lock due, advance `next_run_at`) | **R** (row lock before run) | **R** (row lock before run) |
| **`job_runs`** | **RW** (insert `QUEUED`, cancel, get, list) | **W** (insert `QUEUED` snapshot) | **RW** (claim `RUNNING`, heartbeat, finish) | **RW** (recover expired `RUNNING` / `CANCEL_REQUESTED`) |
| **`outbox_events`** | **W** (insert on manual trigger) | **W** (insert on scheduled fire) | **RWD** (claim `INFLIGHT`, enqueue retry, **delete** on success) | **W** (insert delayed retry row) |
| **`dead_letter_jobs`** | **R** (`GET /v1/dlq`) | — | **W** (insert on exhausted handler failure) | **W** (insert on exhausted lease expiry) |

Whenever a transaction locks both `jobs` and `job_runs`, it **always locks `jobs` first** to prevent deadlocks.

## Key indexes

| Index | Table | Purpose |
| --- | --- | --- |
| `outbox_events_dispatch_ready_idx` *(00006)* | `outbox_events` | Partial index on `(available_at, created_at, id)` `WHERE event_kind = 'JOB_DISPATCH' AND status IN ('PENDING', 'INFLIGHT')` — matches `ClaimNextDispatch` directly and skips `PUBLISHED` / `JOB_CANCEL` rows. |
| `outbox_events_locked_until_idx` | `outbox_events` | Partial index on `(locked_until) WHERE status = 'INFLIGHT'` for visibility-timeout checks. |
| `outbox_events_run_id_idx` | `outbox_events` | Foreign-key lookup by `run_id`. |
| `job_runs_scheduled_occurrence_unique` | `job_runs` | Prevents duplicate `SCHEDULED` runs for the same `(job_id, scheduled_for)`. |
| `job_runs_manual_trigger_unique` | `job_runs` | Enforces per-job `Idempotency-Key` uniqueness for `MANUAL` triggers. |
| `job_runs_active_lease_idx` | `job_runs` | Partial index on `(lease_expires_at) WHERE status IN ('RUNNING', 'CANCEL_REQUESTED')` for watcher recovery. |
| `jobs_next_run_at_idx` | `jobs` | Partial index on `(next_run_at) WHERE next_run_at IS NOT NULL` for scheduler polling. |
| `jobs_schedule_type_id_idx` / `jobs_event_type_id_idx` | `jobs` | Filtered cursor pagination on `GET /v1/job/list`. |
| `job_runs_job_id_id_idx` / `job_runs_status_id_idx` | `job_runs` | Filtered cursor pagination on run listing endpoints. |

## Migrations

| Version | File | Change |
| --- | --- | --- |
| `00001` | `00001_initial_schema.sql` | Creates `jobs`, `job_runs`, `outbox_events`, `dead_letter_jobs`, constraints, and initial indexes. |
| `00002` | `00002_require_scheduled_next_run.sql` | Requires `next_run_at` for scheduled jobs. |
| `00003` | `00003_allow_exhausted_once_schedule.sql` | Allows exhausted `ONCE` jobs to keep `next_run_at IS NULL`. |
| `00004` | `00004_drop_scheduled_run_status.sql` | Drops unused `SCHEDULED` run status value. |
| `00005` | `00005_snapshot_retry_delay.sql` | Snapshots `retry_delay_seconds` onto `job_runs`. |
| `00006` | `00006_outbox_dispatch_partial_index.sql` | Adds partial index `outbox_events_dispatch_ready_idx` matching `ClaimNextDispatch`. |
