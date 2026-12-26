# Lease watcher

`cmd/watcher` scans `RUNNING` and `CANCEL_REQUESTED` runs with a missing or
expired lease. Run it alongside the workers to recover abandoned claims.

- A retryable `RUNNING` run moves to `RETRY_WAIT` and gets a delayed
  `JOB_DISPATCH` row in `outbox_events` (`available_at = retry_at`) in the same
  transaction.
- An exhausted `RUNNING` run becomes `FAILED` with an `OPEN` dead-letter row.
- An expired `CANCEL_REQUESTED` run becomes `CANCELLED` without a retry.

The watcher uses `DATABASE_*` plus `WATCHER_*` settings from
[`.env.example`](../../.env.example). It exposes
`/healthz` on `:8082` by default. It can run as multiple replicas; candidates
are rechecked while holding the job and run locks, so only one replica recovers
each run.

Start it with the other pipeline processes:

```sh
go run ./cmd/watcher
```

## Database access

The scan and each recovery transaction have separate database deadlines.
See [pool overrides](../../internal/config/README.md#per-service-overrides) and
[timeout troubleshooting](../../internal/database/README.md#timeout-troubleshooting).
