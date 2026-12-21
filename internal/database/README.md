# PostgreSQL for Fishstick

[Local setup](#local-setup) · [Pool sizing](#pool-sizing) · [Timeout troubleshooting](#timeout-troubleshooting) · [Lock diagnostics](#lock-diagnostics) · [Integration tests](#integration-tests)

## Local setup

From the repository root, start the development database and apply the
embedded Goose migrations. The credentials below match local Compose only.

```sh
docker compose -f .docker/docker-compose.yml up -d --wait postgres
export DATABASE_URL='postgres://postgres:postgres@localhost:5432/fishstick?sslmode=disable'
go run ./cmd/migrate
```

For an existing database, export its URL and run only the migration command.
Check the target before migrating. Migrations inherit the shared server
timeouts. If a migration needs more time, scope any override to that process.

Continue with the [API quickstart](../../cmd/api/README.md) or the
[full pipeline](../../.docker/README.md). See the [configuration reference](../config/README.md)
for defaults and [SQLC guide](sqlc/README.md) for query generation.

## Pool sizing

Multiply each service’s open cap by its peak replica count, then add the
results. Include overlapping replicas during deployments. Leave room under
`max_connections` for reserved slots, migrations, other clients and maintenance.

With one replica of each service, the default ceiling is **5 × 25 = 125**
connections. Scaling the worker to five replicas raises it to **9 × 25 = 225**.
These are ceilings. Pools open connections on demand, and idle connections
count toward the cap. An open limit of zero removes the cap.

Use [per-service limits](../config/README.md#per-service-overrides) to test
smaller pools under representative traffic. Compare changes in Go’s
`DB.Stats().WaitCount` and `WaitDuration` with `InUse`, request latency and
worker heartbeat delays. Check idle and lifetime closures before shortening
connection lifetimes. Health checks also need access to the pool.

Fishstick leaves `work_mem` to PostgreSQL by default. Check execution plans
and temporary file usage before increasing it. Multiple sorts, hashes and
parallel workers can each consume memory within one query.

## Timeout troubleshooting

A client deadline can expire while waiting for a connection, before PostgreSQL
receives a query. Check pool waits first if there is no corresponding server
activity. The [client deadline](../config/README.md#timeouts) covers different
units of work in each process.

| Process | Scope of one deadline |
| --- | --- |
| API | Request context, including connection acquisition and transaction work |
| Scheduler | One poll transaction across the due batch, including savepoints |
| Watcher | One scan, then a fresh deadline for each recovery transaction |
| Relay | Separate claim, release and completion calls. Broker confirmation happens outside the transaction |
| Worker | Separate lookups, claims, heartbeats and finalization. The handler uses the run’s own timeout |

PostgreSQL applies `statement_timeout` per statement and `lock_timeout` per
lock acquisition attempt. Keep the lock timeout shorter to distinguish lock
waits. The idle transaction limit covers sessions waiting between commands
inside a transaction. It does not expire idle pool connections.

## Lock diagnostics

Look for `sqlstate` and `backend_pid` in Fishstick logs. Code `55P03` can
mean a lock timeout or a failed `NOWAIT` request. Code `40P01` means PostgreSQL
detected a deadlock. Check server logs for resolved deadlocks.

Run the following in the affected database while a wait is active. Each row
pairs a waiting session with a blocker. Query age includes time before the wait.

```sql
SELECT w.pid AS waiting_pid, w.application_name AS waiter,
       now() - w.query_start AS waiting_query_age, w.wait_event,
       p.pid AS blocking_pid, b.application_name AS blocker,
       b.state, now() - b.xact_start AS blocking_transaction_age
FROM pg_stat_activity AS w
CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS p(pid)
LEFT JOIN pg_stat_activity AS b ON b.pid = p.pid
WHERE w.datname = current_database();
```

Check the oldest open transactions, including idle sessions. Compare their PIDs with the blockers above. A long transaction alone does not prove contention.

```sql
SELECT pid, application_name, state, now() - xact_start AS transaction_age,
       now() - state_change AS state_age, wait_event_type, wait_event
FROM pg_stat_activity
WHERE datname = current_database() AND xact_start IS NOT NULL
  AND pid <> pg_backend_pid()
ORDER BY xact_start;
```

## Integration tests

Use a disposable development database whose role can create schemas, tables,
functions and triggers. From the repository root, run the following after
[local setup](#local-setup).

```sh
TEST_DATABASE_URL="$DATABASE_URL" TEST_REQUIRE_DATABASE=true go test -count=1 ./...
```

The database suite verifies session settings and forces a lock timeout on a
second connection before checking that rollback releases the lock. Service
tests also exercise pool waits, recovery and transaction boundaries in isolated
schemas. Without `TEST_DATABASE_URL`, these tests normally skip. Setting
`TEST_REQUIRE_DATABASE=true` makes a missing URL fail the run. Cross-process
tests require the [Compose pipeline](../../.docker/README.md).
