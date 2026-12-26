# Execution worker

The worker consumes `JOB_DISPATCH` JSON containing a `run_id`; it then reads the
run and immutable event snapshot from PostgreSQL. This uses the RabbitMQ intake
path; it does not poll queued rows directly.

Claiming locks the job before the run, increments the fencing token and attempt
count, and assigns a lease. Heartbeats renew the lease and observe cancellation.
Redelivered messages wait for an active lease to expire before reclaiming the
run. The worker also fails an expired final attempt when its delivery returns,
instead of waiting for the watcher. The separate `cmd/watcher` process
proactively recovers expired leases:
attempts remaining schedule a delayed outbox dispatch from the run snapshot;
exhausted attempts create an `OPEN` DLQ row. Both paths clear the old worker and
lease, and stale handlers cannot complete after the state transition.

Configure `DATABASE_*` and `WORKER_*` from
[`.env.example`](../../.env.example). The
development handler registered as `*` returns `{}` successfully for any event
type. Replace it with event-specific handlers before using the worker to execute
real jobs. Handler code must honor its context for cooperative cancellation and
shutdown. `WORKER_STUB_DELAY` slows this development handler for concurrency
checks; it defaults to `0s` and should stay disabled for normal execution.

The lifecycle functions are in [main.go](main.go). PostgreSQL integration tests
cover success, retry exhaustion, cancellation, lease recovery, and fencing when
`TEST_DATABASE_URL` is set.

## Database access

The claim commits before the handler runs. Lookups, heartbeats and finalization
each have their own database deadline.

The worker exits at startup if PostgreSQL or RabbitMQ is unavailable. After the
first successful session, a RabbitMQ disconnect or consumer-channel close is
recovered automatically: the worker waits with jittered exponential backoff
(first wait 250–500 ms, capped at 10 s), reconnects, redeclares the queue, reapplies prefetch, and
restarts the consumer. Sessions reconnect serially, so an in-flight handler
attempts to settle its delivery on the original channel before the new channel is used.
Shutdown cancels backoff waits and interrupts RabbitMQ dialing/handshake. See
[pool overrides](../../internal/config/README.md#per-service-overrides) and
[timeout troubleshooting](../../internal/database/README.md#timeout-troubleshooting).
