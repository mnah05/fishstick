# Scheduler

`cmd/schedular` creates runs for scheduled jobs whose `next_run_at` is due. Each
poll opens a database transaction and locks a bounded batch of due jobs with
`FOR UPDATE SKIP LOCKED`, allowing scheduler replicas to work on separate jobs.

For each job, the scheduler saves an immutable snapshot of the event and retry
settings. A new scheduled occurrence gets a run and a `JOB_DISPATCH` row in
`outbox_events`. The run, dispatch row and schedule advance commit together. A
savepoint isolates each occurrence so one invalid job can remain due while the
rest of the batch commits.

`ONCE` jobs are cleared after their occurrence is recorded. `CRON` jobs advance
to the next future tick using the job's IANA timezone. Missed ticks during
downtime are skipped. Workers read the queue directly from PostgreSQL.
See the [state machine guide](../../docs/state-machines.md).

The scheduler uses `DATABASE_*` plus `SCHEDULER_*` settings from
[`.env.example`](../../.env.example). Start it
with the other pipeline processes:

```sh
go run ./cmd/schedular
```

## Database access

One database deadline covers the entire batch. Savepoints isolate individual
errors but do not restart the deadline.
See [pool overrides](../../internal/config/README.md#per-service-overrides) and
[timeout troubleshooting](../../internal/database/README.md#timeout-troubleshooting).
