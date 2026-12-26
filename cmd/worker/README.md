# Execution worker

Each worker connects independently to PostgreSQL and polls `outbox_events`
for one due `JOB_DISPATCH` row at a time (`FOR UPDATE SKIP LOCKED`). Empty
polls use jittered backoff from 50 ms to 1 s. Connection failures trigger
automatic retries with up to 10 s of backoff. The worker sleeps in Go after
releasing the database connection.

The worker first claims the dispatch row in its own transaction (`INFLIGHT`,
`locked_by = workerID`, 30 s `locked_until` visibility timeout). It then locks
the job before the run, claims the run, and executes the handler outside the
transaction using the immutable run snapshot. Heartbeats renew the lease and
observe cancellation. The dispatch row is deleted only after `HandleDispatch`
returns without error; if the worker fails or crashes mid-flight, another
worker reclaims the row once `locked_until` expires, protected by the fencing
token. A successful run claim increments the fencing token and attempt count
and assigns a lease.

After a committed claim, the [watcher](../watcher/README.md) recovers expired
leases, including cancellations. Run it alongside the workers. Handlers should
make external side effects idempotent because a crash can cause another attempt.

Configure `DATABASE_*` and `WORKER_*` from
[`.env.example`](../../.env.example). The
development handler registered as `*` returns `{}` successfully for any event
type. Replace it with event-specific handlers before using the worker to execute
real jobs. Handler code must honor its context for cooperative cancellation and
shutdown. `WORKER_STUB_DELAY` slows this development handler for concurrency
checks; it defaults to `0s` and should stay disabled for normal execution.

The [worker service](../../internal/service/worker) owns the execution lifecycle.

## Database access

The claim commits before the handler runs. Lookups, heartbeats and finalization
each have their own database deadline.
See [pool overrides](../../internal/config/README.md#per-service-overrides) and
[timeout troubleshooting](../../internal/database/README.md#timeout-troubleshooting).
