# Configuration

`NewConfig()` returns `(*Config, error)`. Handle its error before passing the
configuration to `database.NewPostgres`. Koanf loads defaults, overrides them
with `DATABASE_*` environment variables, and validates the result.

The scheduler, relay, worker, and lease watcher each load separate typed
settings using `SCHEDULER_*`, `RELAY_*`, `WORKER_*`, and `WATCHER_*` variables.
Their poll, lease, queue, and shutdown values are validated independently from
database settings. The API does not need process-specific configuration.
All environment loading, decoding, and empty-override checks use the same
prefix-aware loader; scheduler and watcher share polling validation while
keeping separate environment prefixes and health addresses.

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
| `DATABASE_STATEMENT_TIMEOUT` | `10s` | `statement_timeout` per connection; `0s` disables the limit |
| `DATABASE_LOCK_TIMEOUT` | `5s` | `lock_timeout` per connection; `0s` disables the limit |
| `DATABASE_IDLE_TX_TIMEOUT` | `30s` | `idle_in_transaction_session_timeout` per connection; `0s` disables the limit |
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
migration process when needed. Setting any timeout to `0s` disables that limit.
