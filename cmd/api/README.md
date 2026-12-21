# Run the API

Follow [PostgreSQL setup](../../internal/database/README.md#local-setup) to
export `DATABASE_URL` and apply migrations. In the same shell, run
`go run ./cmd/api` from the repository root.

The API checks database connectivity before serving requests. Set
[API pool limits](../../internal/config/README.md#per-service-overrides)
before startup. The request deadline includes time waiting for a connection.
The HTTP write timeout is 10 seconds, so increasing the database deadline
alone cannot extend the response window.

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
that run again; use a new key for another execution. Both the run and its pending
outbox event are committed together. Start `cmd/relay` and `cmd/worker` with
RabbitMQ configuration to publish and execute the queued run. Run `cmd/watcher`
as part of the pipeline to recover worker leases that expire without a
redelivered message.

Full route list: [internal/api/README.md](../../internal/api/README.md).

The server listens on `:8080` and has no authentication. On SIGINT/SIGTERM it
stops accepting new work (new requests get `503`) and drains in-flight requests,
including their database transactions, for up to ten seconds before closing the
pool. A second signal exits immediately.
