# Repository Guidelines

## Project structure

Fishstick is a Go service for scheduling and executing jobs. Run commands from the repository root.

- `cmd/` contains the API, scheduler (spelled `schedular` on disk), worker, lease watcher, and migration runner.
- `internal/` holds shared packages for HTTP handlers, configuration, messaging, scheduling, and database access.
- `internal/database/migrations/` contains Goose migrations. SQLC reads these files to determine the schema.
- `test/` contains integration and end-to-end suites. Package tests also live beside the Go files they exercise.
- `docs/` describes run states, cancellation, dead letters, database schema ([`docs/database-schema.md`](docs/database-schema.md)), and a full file map ([`docs/INDEX.md`](docs/INDEX.md)). `.docker/` contains Compose workflows.

Start with [`docs/INDEX.md`](docs/INDEX.md) to find the file responsible for any route, service, query, or test. Fishstick uses a pure PostgreSQL `outbox_events` queue (`FOR UPDATE SKIP LOCKED`, no Redis/RabbitMQ/relay) and a 3-file API entry (`cmd/api/main.go` → `internal/router/router.go` → `internal/router/routes.go`).

## Build and run locally

Use the Go version specified in `go.mod`. Run `go build ./...` to compile all packages and `go vet ./...` for static checks.

Start PostgreSQL, apply migrations, and launch the API with the local development credentials.

```sh
docker compose -f .docker/docker-compose.yml up -d --wait postgres
export DATABASE_URL='postgres://postgres:postgres@localhost:5432/fishstick?sslmode=disable'
go run ./cmd/migrate
go run ./cmd/api
```

Fishstick reads exported environment variables. It does not load dotenv files automatically. See [.env.example](.env.example) for settings and the [Compose guide](.docker/README.md) for the local PostgreSQL pipeline.

## Coding conventions

Format changed Go files with `gofmt -w`. Use tabs for indentation, lowercase package names, and Go mixed-case identifiers. Edit SQL in `internal/database/sqlc/queries/` and regenerate bindings with `sqlc generate -f internal/database/sqlc/sqlc.yaml`. Include generated changes in the same commit.

When locking both records, lock the job before the run. Preserve fencing checks and commit run changes with their required outbox events.

## Testing

Use Go’s `testing` package. Name files `*_test.go` and functions `TestBehavior`. Add a regression test for each bug fix.

Run `go test ./...` for local checks. Database tests can skip without a URL. To require PostgreSQL tests against a disposable development database, run the following.

```sh
TEST_DATABASE_URL="$DATABASE_URL" TEST_REQUIRE_DATABASE=true go test -race -count=1 ./...
```

CI collects coverage without enforcing a percentage threshold.

## Commits and pull requests

Use short imperative subjects such as `Combine run and outbox inserts`. Recent documentation commits use `docs:`. Describe the behavior change, link related issues, list checks run or skipped, and flag migration or configuration changes.
