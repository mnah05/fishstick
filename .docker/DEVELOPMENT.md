# Local development cluster

Requirements: Docker Engine with a running daemon, modern Docker Compose v2 (including up --wait), and GNU Make. Host Go is not required: the existing application Dockerfile and the test Dockerfile use Go 1.27.3, matching go.mod. Images and Go dependencies require network access on the first build.

From the repository root:

```sh
make up
make health
make ps
make logs
make down
```

The default fleet is one API, two schedulers, three workers, and one watcher, sharing PostgreSQL 16. PostgreSQL health gates the one-shot migration runner; successful migrations gate the application services. Workers already append a hostname and unique process token to their configured identity. Containers have independent health ports, so scheduler replicas do not conflict.

The API is available at http://localhost:8080. PostgreSQL is not published to the host. Services use the internal postgres hostname. The development database uses a named volume; make down preserves it. Credentials are local-only sample credentials, not production secrets. No Redis or PGMQ extension is needed.

Scale the fleet with:

```sh
make up SCHEDULERS=2 WORKERS=6
```

Each application process caps its database pool at 10 connections. Account for all replicas and leave database headroom when scaling. Long-running services restart unless explicitly stopped. Startup waits for database/API/scheduler/watcher health; workers have no HTTP health endpoint, so job completion must be checked separately.

## Smoke check

```sh
curl -fsS http://localhost:8080/v1/health/db
curl -fsS -X POST http://localhost:8080/v1/job/create \
  -H 'Content-Type: application/json' \
  -d '{"name":"hello","event_type":"ping","schedule_type":"MANUAL","payload":{"msg":"hi"}}'
# Copy the returned job ID into JOB_ID:
JOB_ID='<job-id>'
curl -fsS -X POST "http://localhost:8080/v1/job/trigger/$JOB_ID" \
  -H 'Idempotency-Key: dev-first-run-001'
curl -fsS "http://localhost:8080/v1/job/$JOB_ID/runs"
```

Confirm the run reaches SUCCEEDED. The current worker is a development stub that returns an empty result; this does not verify a real external job action. To exercise recovery, use a nonzero worker delay and a disposable job, interrupt its worker while RUNNING, and confirm another worker/watcher recovers the expired lease. Do not claim this behavior is verified until exercised.

## Isolated checks

```sh
make config
make test
```

make test builds a dedicated CGO-enabled test image (with the C compiler needed by the Go race detector), applies migrations, builds packages, runs vet, and runs race-enabled tests with a required database. It uses the separate fishstick-test Compose project and a temporary PostgreSQL data directory. Its exit trap removes only that test project's containers/volumes, never the fishstick-dev database. Live-fleet E2E testing remains documented in .docker/README.md; this test command does not replace that acceptance suite.

## Coding environment and deployment boundaries

The coding environment should select Go 1.27.3 and download modules during preparation. Starting this Compose fleet also requires a Docker daemon; runtime installation alone does not establish Docker support. Check docker info and docker compose version in an actual coding session before using make up there. Without Docker, a separate native PostgreSQL/process setup is required.

This is a single-machine development fleet, not a highly available multi-machine deployment. Do not expose the unauthenticated API or sample database credentials publicly. Production needs authentication, managed secrets, backups, TLS, and an orchestrator or managed service.

## Verification status

These files were prepared through GitHub without command execution. Compose parsing, image builds, migrations, startup, smoke checks, crash recovery, and tests still need execution. No successful runtime verification is claimed.
