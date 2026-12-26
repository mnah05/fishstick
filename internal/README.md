# Internal packages

The API uses Echo, generated SQLC queries, and one shared PostgreSQL connection
pool. Start with [the local setup guide](../cmd/api/README.md).

## Package responsibilities

| Package | Responsibility |
| --- | --- |
| `config` | Load and validate shared database and process-specific environment variables |
| `database` | Open the pool, apply embedded goose migrations |
| `database/sqlc` | Generated queries and database models |
| `router`, `middleware` | Echo setup (`router.go`: `Deps`, `New`, `NewTest`), request deadlines and single `/v1` route index (`routes.go`) |
| `handler` | Decode requests and render responses and errors |
| `model` | Feature inputs, validation, domain records and response shapes |
| `service` | Use cases, scheduling decisions, transaction boundaries, SQLC calls, lock acquisition and row conversion |
| `runstatus` | Persisted run-status registry and state predicates |
| `messaging` | Dispatch payload codec |
| `process` | Shared database poller, health endpoint, and shutdown runtime |
| `instanceid` | Unique per-process lease-owner identifiers |

## Database access

Each service owns one pool and closes it on shutdown. The API passes the
request deadline to SQLC queries. Update, trigger and cancellation services
finish transactions before writing responses. Worker claims and watcher
recovery use `database.LockJobRunForUpdate` to lock the job before the run.

- [Configure service pools and timeouts](config/README.md)
- [Apply migrations, diagnose waits and run integration tests](database/README.md)
- [Generate SQLC queries](database/sqlc/README.md)
- [Explore API routes](router/README.md)
- [Follow run and outbox transitions](../docs/state-machines.md)
