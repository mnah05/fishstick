# Outbox relay

The relay owns the `PENDING`/`INFLIGHT`/`PUBLISHED` outbox transitions. It
claims dispatch batches with `FOR UPDATE SKIP LOCKED`, publishes persistent
JSON to RabbitMQ, waits for broker confirms, then records `PUBLISHED`. A publish
failure returns the row to `PENDING` with bounded backoff. Expired locks can be
claimed by another relay process. There is no terminal publish-failure state:
`publish_attempts` has no ceiling, so rows that can never publish keep retrying
at the five-minute backoff cap.

Retry dispatch rows are written transactionally by the worker after handler
failures and by the lease watcher after expired worker leases. The relay uses
their `available_at` time so retries are not published before `retry_at`.

Set `DATABASE_URL` and the `RELAY_*` variables in
[`.env.example`](../../.env.example). The relay
declares a durable exchange and worker queue before polling. It exits at startup
if PostgreSQL or RabbitMQ is unavailable. Delivery is at least once: if RabbitMQ
accepts a message but PostgreSQL cannot record the confirmation, a later publish
may duplicate it; run claims are idempotent and fenced.

The batch loop and `Publisher` interface are in [main.go](main.go). The
integration test injects a fake publisher to check release and publish state
without needing RabbitMQ.

## Database access

Claim, release and completion each have a separate database deadline.
RabbitMQ publishing and confirmation hold no open database transaction.
See [pool overrides](../../internal/config/README.md#per-service-overrides) and
[timeout troubleshooting](../../internal/database/README.md#timeout-troubleshooting).
