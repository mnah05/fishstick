# Docker Compose workflows

`docker-compose.yml` starts PostgreSQL 16 (using the `ghcr.io/pgmq/pg16-pgmq`
image, though Fishstick uses a pure `outbox_events` queue table with no
extension required) on `127.0.0.1:5432`. Apply the Fishstick migrations
before starting the API or workers. The E2E overlay runs migrations
automatically, then starts the API, schedulers, workers, lease watcher and Go
test runner.

## Run scaled E2E

From the repository root:

```sh
docker compose \
  -f .docker/docker-compose.yml \
  -f .docker/docker-compose.e2e.yml \
  -p fishstick-e2e \
  --profile e2e \
  up --build --scale schedular=3 --scale worker=9 \
  --abort-on-container-exit --exit-code-from e2e e2e
```

The runner sets `TEST_REQUIRE_DATABASE=1` and runs `go test -count=1 -v ./...`.
The scaled workflow uses three schedulers with a batch size of one and nine
workers. Each worker ID includes its configured label, hostname and a unique
process token. A two-second stub delay makes execution ownership observable.

The pure PostgreSQL queue (`outbox_events`) acceptance criteria are one run
per scheduled occurrence, preserved retry snapshots, concurrent execution
across the worker pool and a drained queue (`outbox_events` empty) after
successful completion. Verify these for manual and scheduled runs, twelve
simultaneous scheduled jobs and increasing bursts of 18 to 288 runs. Use
`E2E_LOAD_BATCHES` to select another load profile.

For a fixed-rate test, set `E2E_TARGET_RPS` and `E2E_RATE_DURATION`. The rate
test records offered requests/sec, trigger errors, failed or missing jobs,
completion throughput, and queue size. It stops if either job failures or
trigger errors exceed 5%. `WORKER_STUB_DELAY` sets the test handler delay; use a
short delay when measuring high end-to-end completion rates.

See [docs/e2e-results.md](../docs/e2e-results.md) for the latest pure
PostgreSQL fleet run as well as historical pre-migration benchmarks.

Compose exits with the E2E test runner's status. Clean up the containers and
throwaway database volume afterward:

```sh
docker compose \
  -f .docker/docker-compose.yml \
  -f .docker/docker-compose.e2e.yml \
  -p fishstick-e2e \
  --profile e2e down -v --remove-orphans
```

The E2E stack uses local-only sample database credentials. Do not
reuse them for a deployed environment.
