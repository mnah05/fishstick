# Configuration

`NewConfig()` returns `(*Config, error)`. Handle its error before passing the
configuration to `database.NewPostgres`. Koanf loads defaults, overrides them
with `DATABASE_*` environment variables, and validates the result.

The scheduler, relay, worker, and lease watcher each load separate typed
settings using `SCHEDULER_*`, `RELAY_*`, `WORKER_*`, and `WATCHER_*` variables.
Their poll, lease, queue, and shutdown values are validated independently from
database settings. The API also accepts pool overrides.


Export the variables shown in `.env.example` before starting the application.
Dotenv files are not loaded automatically. The example connection URL is for
local development; configure the deployment's database credentials and TLS
settings in `DATABASE_URL`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | Required | PostgreSQL connection URL or pgx connection string |
| `DATABASE_MAX_OPEN_CONNS` | `25` | Maximum open connections; `0` means unlimited |
| `DATABASE_MAX_IDLE_CONNS` | `5` | Maximum retained idle connections; `0` disables retention |
| `DATABASE_CONN_MAX_LIFETIME` | `30m` | Maximum connection lifetime; `0s` disables expiry |
| `DATABASE_CONN_MAX_IDLE_TIME` | `5m` | Maximum idle connection age; `0s` disables idle expiry |
| `DATABASE_CONNECT_TIMEOUT` | `5s` | Connection timeout; must be positive |
| `DATABASE_STATEMENT_TIMEOUT` | `10s` | `statement_timeout` per connection; `0s` inherits the server or URL setting |
| `DATABASE_LOCK_TIMEOUT` | `5s` | `lock_timeout` per connection; `0s` inherits the server or URL setting |
| `DATABASE_IDLE_TX_TIMEOUT` | `30s` | `idle_in_transaction_session_timeout` per connection; `0s` inherits the server or URL setting |
| `DATABASE_TX_TIMEOUT` | `15s` | Client-side deadline for an API request or database transaction; `0s` disables the deadline |
| `SCHEDULER_INTERVAL` | `5s` | Time between polls for jobs whose `next_run_at` has arrived |
| `SCHEDULER_BATCH_SIZE` | `100` | Maximum due jobs selected in one polling transaction |
| `SCHEDULER_SHUTDOWN_GRACE` | `10s` | Maximum time allowed for the health endpoint to shut down |
| `SCHEDULER_HEALTH_ADDRESS` | `:8081` | Address for the scheduler's `/healthz` endpoint |
| `WATCHER_INTERVAL` | `5s` | Time between scans for expired worker leases |
| `WATCHER_BATCH_SIZE` | `100` | Maximum expired runs considered in one polling pass |
| `WATCHER_SHUTDOWN_GRACE` | `10s` | Maximum time allowed for the health endpoint to shut down |
| `WATCHER_HEALTH_ADDRESS` | `:8082` | Address for the watcher's `/healthz` endpoint |

Durations use Go duration syntax, such as `250ms`, `5s`, or `30m`. Negative pool
settings and idle limits above a nonzero open limit are rejected. An explicitly
empty numeric or duration environment value is invalid; unset the variable to
use its default. Scheduler and watcher durations and batch sizes must be
positive, and explicitly empty process values are rejected too.

The server-side timeouts are applied as connection startup parameters, so they
bound every statement, lock wait, and transaction left idle. A timeout supplied
directly in `DATABASE_URL` (for example `?statement_timeout=2000`) takes
precedence over the matching `DATABASE_*` default. Migrations may legitimately
run longer than the request defaults; override the timeout variables for the
migration process when needed. A zero server timeout in Fishstick omits that startup
parameter. Use an explicit URL parameter of zero to disable a server limit.
The positive connect timeout overrides pgx connect_timeout. The client deadline
includes waiting for a pool connection and applies separately to relay database
calls and watcher scans. Zero removes this extra client deadline. Keep the lock
timeout shorter than the statement timeout to distinguish lock failures.

## Pool sizing

NewServiceConfig validates shared settings first. Each process can override
DATABASE_MAX_OPEN_CONNS and DATABASE_MAX_IDLE_CONNS by prefixing either name
with API_, SCHEDULER_, WATCHER_, RELAY_ or WORKER_. For example, setting
RELAY_DATABASE_MAX_OPEN_CONNS=2 requires RELAY_DATABASE_MAX_IDLE_CONNS=2
or lower if the shared idle limit is 5. Migrations use shared limits only.

Budget the sum of peak replica counts times each open cap, including rolling
deployment overlap. Keep that sum below max_connections after subtracting
reserved slots, migrations, other clients and operational headroom. One of
each service allows 125 connections at defaults. Zero open connections means
unlimited capacity and prevents enforcing a finite budget. Idle connections
count toward the cap. Single-loop pollers may need fewer connections than
concurrent API handlers. Include health checks and worker heartbeats when
testing smaller pools. Compare DB.Stats WaitCount and WaitDuration deltas,
InUse, connection closures, lease renewals and request latency under load.

Leave work_mem inherited unless query plans and temporary file metrics show
spills worth addressing. Multiple sort or hash nodes and parallel workers can
each consume memory. A direct work_mem URL parameter affects every connection
in that process. No global database changes are needed.

## Lock diagnostics

Correlate backend_pid in logs with live sessions. SQLSTATE 55P03 includes
lock timeouts and NOWAIT failures. 40P01 identifies deadlocks. PostgreSQL
can resolve a deadlock before inspection, so retain server logs.

```sql
SELECT w.pid AS waiting_pid, w.application_name AS waiter,
       now() - w.query_start AS waiting_query_age, w.wait_event,
       p.pid AS blocking_pid, b.application_name AS blocker,
       b.state, now() - b.xact_start AS blocking_transaction_age
FROM pg_stat_activity AS w
CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS p(pid)
LEFT JOIN pg_stat_activity AS b ON b.pid = p.pid
WHERE w.datname = current_database();

SELECT pid, application_name, state, now() - xact_start AS transaction_age,
       now() - state_change AS state_age, wait_event_type, wait_event
FROM pg_stat_activity
WHERE datname = current_database() AND xact_start IS NOT NULL
  AND pid <> pg_backend_pid()
ORDER BY xact_start;
```
