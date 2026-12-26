# Job run cancellation

PostgreSQL stores the authoritative state. The API records a cancellation request;
the worker observes it during lease heartbeats and stops the handler through its
`context.Context`. A cooperative handler ends in `CANCELLED`.

Run statuses are `QUEUED`, `RUNNING`, `RETRY_WAIT`, `CANCEL_REQUESTED`,
`SUCCEEDED`, `FAILED`, and `CANCELLED`. The source value
`trigger_source = 'SCHEDULED'` identifies scheduler-created runs and is not a
run status.

## Transitions

| Current state | Request / event | Result |
| --- | --- | --- |
| `QUEUED`, `RETRY_WAIT` | Cancel API request | `CANCELLED` immediately |
| `RUNNING` | Cancel API request | `CANCEL_REQUESTED`; worker stops cooperatively |
| `CANCEL_REQUESTED` | Worker handler stops | `CANCELLED` |
| `CANCEL_REQUESTED` | Lease expires after worker crash | Worker recovery finalizes `CANCELLED` |
| `RUNNING` | Lease expires | Lease watcher retries or dead-letters according to attempts remaining |
| Terminal state | Cancel API request | Conflict; terminal state is preserved |

`CancelRun` makes the API transition conditional. Immediate cancellation of
`QUEUED` or `RETRY_WAIT` sets `cancel_requested_at`, `cancelled_at`, and
`finished_at` to the same request time and clears `retry_at`. An existing outbox event may still be delivered, but the
worker cannot claim the cancelled run. Cancelling `RUNNING` changes the status
to `CANCEL_REQUESTED` and sets `cancel_requested_at`
(and optional `cancel_reason`); `cancelled_at`, `finished_at`, and `retry_at`
stay unchanged until a later transition finishes the run. Repeating cancel on
`CANCEL_REQUESTED` changes no columns.

Worker completion queries also check `worker_id` and `fencing_token`; a worker
whose lease was reclaimed cannot overwrite the current owner. Heartbeats extend
the lease and check for `CANCEL_REQUESTED`. Cancellation is cooperative: Go
cannot stop a handler that ignores its context.

The lease watcher only processes expired `RUNNING` runs. Expired
`CANCEL_REQUESTED` runs remain on the worker's cancellation recovery path and
become `CANCELLED`; they are not retried or dead-lettered by the watcher.

The worker uses the database state directly and does not publish a separate
`JOB_CANCEL` message. The outbox schema still permits that event kind for a
future integration.

## Related files

- API behavior: [`internal/api/README.md`](../internal/api/README.md)
- State owners and transition table: [`state-machines.md`](state-machines.md)
- SQL transitions: [`internal/database/sqlc/queries/job_runs.sql`](../internal/database/sqlc/queries/job_runs.sql)
