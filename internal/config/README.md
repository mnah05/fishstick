# Fishstick configuration

Export settings before starting each process. Fishstick reads the environment
at startup and does not load dotenv files. See the [example environment](../../.env.example)
for local values and the [PostgreSQL guide](../database/README.md) for setup,
connection budgeting and lock diagnostics.

## Connection pools

Each process opens one pool. Start with these shared settings.

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | Required | PostgreSQL connection URL or pgx connection string |
| `DATABASE_MAX_OPEN_CONNS` | `25` | Maximum open connections. `0` means unlimited |
| `DATABASE_MAX_IDLE_CONNS` | `5` | Maximum retained idle connections. `0` disables retention |
| `DATABASE_CONN_MAX_LIFETIME` | `30m` | Maximum connection lifetime. `0s` disables expiry |
| `DATABASE_CONN_MAX_IDLE_TIME` | `5m` | Maximum idle connection age. `0s` disables idle expiry |
| `DATABASE_CONNECT_TIMEOUT` | `5s` | Positive connection timeout |

### Per-service overrides

`NewServiceConfig` validates the shared settings first, then applies and
validates the two optional limits for the selected service. Each omitted
limit inherits its shared value. The migration command uses `NewConfig`
and reads only shared database settings.

| Process | Maximum open | Maximum idle |
| --- | --- | --- |
| API | `API_DATABASE_MAX_OPEN_CONNS` | `API_DATABASE_MAX_IDLE_CONNS` |
| Scheduler | `SCHEDULER_DATABASE_MAX_OPEN_CONNS` | `SCHEDULER_DATABASE_MAX_IDLE_CONNS` |
| Watcher | `WATCHER_DATABASE_MAX_OPEN_CONNS` | `WATCHER_DATABASE_MAX_IDLE_CONNS` |
| Worker | `WORKER_DATABASE_MAX_OPEN_CONNS` | `WORKER_DATABASE_MAX_IDLE_CONNS` |

For example, cap a worker at two connections and keep one idle between polls.
The other processes retain their shared limits.

```sh
export WORKER_DATABASE_MAX_OPEN_CONNS=2
export WORKER_DATABASE_MAX_IDLE_CONNS=1
```

Limits must be nonnegative. Idle cannot exceed a positive open limit.
Setting only the open cap to two would fail with the default idle limit of five.

## Timeouts

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_STATEMENT_TIMEOUT` | `10s` | `statement_timeout` per connection. `0s` inherits the server or URL setting |
| `DATABASE_LOCK_TIMEOUT` | `5s` | `lock_timeout` per connection. `0s` inherits the server or URL setting |
| `DATABASE_IDLE_TX_TIMEOUT` | `30s` | `idle_in_transaction_session_timeout` per connection. `0s` inherits the server or URL setting |
| `DATABASE_TX_TIMEOUT` | `15s` | Client-side deadline for [database work by service](../database/README.md#timeout-troubleshooting). `0s` disables the deadline |

Use Go durations such as `250ms`, `5s` or `30m`. Negative durations and
empty numeric or duration overrides are invalid. Unset a variable to restore
its default.

- `DATABASE_CONNECT_TIMEOUT` controls the initial ping and future connections.
  It overrides the connection string’s `connect_timeout`.
- Direct URL parameters such as `statement_timeout=2000` take precedence over
  the matching server timeout above. A duration of `0s` in the environment
  omits the startup setting. An explicit URL value of zero disables that server limit.
- `DATABASE_TX_TIMEOUT=0s` removes Fishstick’s extra client deadline. Parent
  cancellation and PostgreSQL limits still apply.

## API server

`NewAPIConfig` loads HTTP server settings from `API_*` environment variables.

| Variable | Default | Meaning |
| --- | --- | --- |
| `API_LISTEN_ADDRESS` | `:8080` | TCP address the API server listens on |
| `API_READ_HEADER_TIMEOUT` | `5s` | Maximum time allowed to read request headers |
| `API_READ_TIMEOUT` | `10s` | Maximum duration for reading the entire request |
| `API_WRITE_TIMEOUT` | `10s` | Maximum duration before timing out response writes |
| `API_IDLE_TIMEOUT` | `60s` | Maximum time to wait for the next keep-alive request |
| `API_SHUTDOWN_GRACE` | `10s` | Maximum time allowed for in-flight requests to drain on shutdown |

## Scheduler and watcher

| Variable | Default | Meaning |
| --- | --- | --- |
| `SCHEDULER_INTERVAL` | `5s` | Time between polls for jobs whose `next_run_at` has arrived |
| `SCHEDULER_BATCH_SIZE` | `100` | Maximum due jobs selected in one polling transaction |
| `SCHEDULER_SHUTDOWN_GRACE` | `10s` | Maximum time allowed for the health endpoint to shut down |
| `SCHEDULER_HEALTH_ADDRESS` | `:8081` | Address for the scheduler's `/healthz` endpoint |
| `WATCHER_INTERVAL` | `5s` | Time between scans for expired worker leases |
| `WATCHER_BATCH_SIZE` | `100` | Maximum expired runs considered in one polling pass |
| `WATCHER_SHUTDOWN_GRACE` | `10s` | Maximum time allowed for the health endpoint to shut down |
| `WATCHER_HEALTH_ADDRESS` | `:8082` | Address for the watcher's `/healthz` endpoint |

Polling intervals, batch sizes and shutdown grace periods must be positive.
Batch sizes must fit a signed 32-bit integer. Health addresses cannot be blank.
The scheduler executable is spelled `cmd/schedular` and uses `SCHEDULER_*`.

## Worker

Each process polls the `outbox_events` queue table in PostgreSQL and executes
one run at a time. Increase the number of worker processes for parallel
execution. The connection pool can serve other queries between polls.

| Variable | Default | Meaning |
| --- | --- | --- |
| `WORKER_WORKER_ID` | `worker-1` | Prefix for the unique execution owner |
| `WORKER_LEASE_DURATION` | `60s` | Lease assigned on claim and renewed on heartbeat |
| `WORKER_HEARTBEAT_INTERVAL` | `15s` | Positive interval shorter than the lease duration |
| `WORKER_SHUTDOWN_GRACE` | `30s` | Time allowed for the active handler to stop |
| `WORKER_STUB_DELAY` | `0s` | Development handler delay |
