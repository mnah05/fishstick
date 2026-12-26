# Run the API

Follow [PostgreSQL setup](../../internal/database/README.md#local-setup) to
export `DATABASE_URL` and apply migrations. In the same shell, run
`go run ./cmd/api` from the repository root.

The API checks database connectivity before serving requests. Set
[API pool limits](../../internal/config/README.md#per-service-overrides)
before startup. The request deadline includes time waiting for a connection.
The HTTP write timeout defaults to 10 seconds (`API_WRITE_TIMEOUT`), so
increasing the database deadline alone cannot extend the response window.

## Try the API

Health:

```sh
curl -s http://localhost:8080/v1/health/db | jq .
```

Jobs (replace `<job-id>` with an id returned by the create or list endpoint):

```sh
curl -s 'http://localhost:8080/v1/job/get/<job-id>' | jq .
curl -s 'http://localhost:8080/v1/job/list?limit=10' | jq .
curl -s 'http://localhost:8080/v1/job/<job-id>/runs?limit=5' | jq .
# Use a run id from the runs response:
curl -s 'http://localhost:8080/v1/job/<job-id>/run/<run-id>' | jq .
```

Create job (server assigns id):

```sh
curl -s -X POST http://localhost:8080/v1/job/create \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "local-test",
    "event_type": "ping",
    "schedule_type": "MANUAL"
  }' | jq .
```

Replace `<job-id>` with the created ID to trigger a run.

```sh
curl -i -X POST 'http://localhost:8080/v1/job/trigger/<job-id>' \
  -H 'Idempotency-Key: local-trigger-001'
```

Returns `202` with the queued run. Repeat the same key for the same job to get
that run again. Use a new key for another execution. The run and its
`outbox_events` dispatch row commit in the same transaction. Start `cmd/worker`
and `cmd/watcher` with the same database configuration to execute work and
recover expired leases.

Full route list: [internal/router/README.md](../../internal/router/README.md).

The server defaults to `:8080` (configurable via `API_*` settings in
[internal/config/README.md](../../internal/config/README.md#api-server)) and has
no authentication. On SIGINT/SIGTERM it stops accepting new work (new requests
get `503`) and drains in-flight requests, including their database transactions,
for up to `API_SHUTDOWN_GRACE` (default `10s`) before closing the pool. A second
signal exits immediately.
