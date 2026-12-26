# Fishstick — API Quick Reference & Trace Guide

A 2-minute cheat sheet for every `/v1` endpoint, what it does, which files serve
it, and how to call it. For full request/response contracts and validation rules,
see [internal/router/README.md](../internal/router/README.md).

## Request flow

```text
cmd/api/main.go
  └─ internal/router/router.go     (Deps{DB, TxTimeout}, Echo, middleware)
       └─ internal/router/routes.go (all 12 routes)
            └─ internal/handler/<feature>.go    (decode, status code, JSON)
                 └─ internal/service/<feature>.go (rules, tx, locks)
                      └─ internal/repository/<feature>.go → sqlc
```

## All 12 endpoints at a glance

| Group | Method | Path | Handler method | Success |
| --- | --- | --- | --- | --- |
| **Health** | `GET` | `/v1/health/db` | `health.go → DatabaseHealth` | `200` (`503` if DB down) |
| **Jobs** | `POST` | `/v1/job/create` | `job.go → CreateJob` | `201` created · `200` replay |
| **Jobs** | `GET` | `/v1/job/get/:job_id` | `job.go → GetJob` | `200` job + `latest_run` + `run_counts` |
| **Jobs** | `GET` | `/v1/job/list` | `job.go → ListJobs` | `200` paginated page |
| **Jobs** | `POST` | `/v1/job/update/:job_id` | `job.go → UpdateJob` | `200` updated job |
| **Jobs** | `POST` | `/v1/job/trigger/:job_id` | `job.go → TriggerJob` | `202` queued run (or replay) |
| **Runs** | `GET` | `/v1/list_runs` | `run.go → ListRuns` | `200` filtered page of all runs |
| **Runs** | `GET` | `/v1/job/:job_id/runs` | `run.go → ListJobRuns` | `200` page of runs for job |
| **Runs** | `GET` | `/v1/job/:job_id/run/:run_id` | `run.go → GetJobRun` | `200` single run (`404` if wrong job) |
| **Runs** | `POST` | `/v1/cancel_run/:run_id` | `run.go → CancelRun` | `200` immediate/idempotent · `202` requested |
| **DLQ** | `GET` | `/v1/dlq` | `dlq.go → ListDeadLetters` | `200` filtered page |
| **DLQ** | `GET` | `/v1/dlq/:run_id` | `dlq.go → GetDeadLetter` | `200` single entry |

## Quick curl cheatsheet

```sh
# 1. Health
curl -s http://localhost:8080/v1/health/db | jq .

# 2. Create a job (MANUAL | ONCE | CRON)
curl -s -X POST http://localhost:8080/v1/job/create \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: create-001' \
  -d '{"name":"email","event_type":"send_email","schedule_type":"MANUAL","payload":{"to":"a@b.com"}}' | jq .

# 3. Get / list jobs
curl -s http://localhost:8080/v1/job/get/<job_id> | jq .
curl -s 'http://localhost:8080/v1/job/list?limit=10' | jq .

# 4. Update a job (partial update; blocked with 409 JOB_BUSY if lease is active)
curl -s -X POST http://localhost:8080/v1/job/update/<job_id> \
  -H 'Content-Type: application/json' \
  -d '{"name":"email-v2"}' | jq .

# 5. Trigger a manual run (no body; requires Idempotency-Key)
curl -s -X POST http://localhost:8080/v1/job/trigger/<job_id> \
  -H 'Idempotency-Key: run-001' | jq .

# 6. List / get runs
curl -s 'http://localhost:8080/v1/list_runs?status=SUCCEEDED&limit=10' | jq .
curl -s 'http://localhost:8080/v1/job/<job_id>/runs?limit=10' | jq .
curl -s http://localhost:8080/v1/job/<job_id>/run/<run_id> | jq .

# 7. Cancel a run (body optional)
curl -s -X POST http://localhost:8080/v1/cancel_run/<run_id> \
  -H 'Content-Type: application/json' \
  -d '{"reason":"user stopped"}' | jq .

# 8. Dead-letter queue (read-only)
curl -s 'http://localhost:8080/v1/dlq?resolution_status=OPEN&limit=10' | jq .
curl -s http://localhost:8080/v1/dlq/<run_id> | jq .
```

## Error envelope & status codes

All handler errors return a **single** JSON object:

```json
{"error":{"code":"VALIDATION_ERROR","message":"..."}}
```

| HTTP | Code | When |
| --- | --- | --- |
| `400` | `VALIDATION_ERROR` | Invalid UUID, invalid UTF-8 / NUL / >2,048-byte `Idempotency-Key`, malformed/trailing JSON, invalid schedule/cron, bad cursor/limit |
| `404` | `NOT_FOUND` | Unknown job, run, wrong `(job_id, run_id)` pair, or DLQ entry |
| `409` | `JOB_BUSY` | Update attempted while a run holds an active unexpired lease |
| `409` | `RUN_ALREADY_TERMINAL` | Cancel attempted on `SUCCEEDED`, `FAILED`, or `CANCELLED` |
| `409` | `IDEMPOTENCY_KEY_REUSED` | Same `Idempotency-Key` reused with a different request hash |
| `500` | `INTERNAL_ERROR` | Unexpected database/internal error |
| `503` | `DATABASE_UNAVAILABLE` | Health check failed (`SELECT 1`) |

## Key files to review for API behavior

- **Routes index:** [internal/router/routes.go](../internal/router/routes.go)
- **Echo & middleware:** [internal/router/router.go](../internal/router/router.go), [internal/middleware/echo.go](../internal/middleware/echo.go)
- **Handlers:** [internal/handler/handle.go](../internal/handler/handle.go), [errors.go](../internal/handler/errors.go), [job.go](../internal/handler/job.go), [run.go](../internal/handler/run.go), [dlq.go](../internal/handler/dlq.go), [health.go](../internal/handler/health.go)
- **Validation:** [internal/model/validation/text.go](../internal/model/validation/text.go), [validate.go](../internal/model/validation/validate.go)
- **Regression tests:** [test/api/regression_test.go](../test/api/regression_test.go)
