# Fishstick refactor plan

Baseline `6d96f72`. This is an implementation plan for maintainers. Production changes are ready for phase 2 review. Test migration, automated verification and the commit are pending.

**Goal.** A developer tracing any HTTP feature should find its route, input, handler, service, repository and tests by feature name. A developer tracing a background operation should enter the same service and repository layers through a poller or delivery handler. The final change set must run all six binaries against the existing schema, messages and clients.

## Delivery order

One working tree, one review of the complete implementation, one final commit. The numbered engineering steps below describe scope within phases. Test instructions embedded in those steps are acceptance criteria for phases 3 and 4.

| Phase | Work | Exit condition |
|---|---|---|
| 1. Code changes | Reproduce reported bugs manually against the original revision with disposable fixtures. Record evidence without adding tests. Make the production fixes below, regenerate affected SQLC bindings, then extract the architecture. Format and build the binaries. | All production changes are present and uncommitted. No new tests or suite runs yet. |
| 2. Your review | Present the entire change set including new files, generated code, intentional behavior changes, open policy choices and build result. Stop for your review once. | Incorporate your feedback and proceed when you approve the implementation. |
| 3. Unit tests | Move affected tests, update imports and add regression cases. Verify failures against the original behavior where applicable. Run unit tests and static checks. | Unit checks pass without weakening assertions. |
| 4. Integration and E2E | Run real PostgreSQL cases, then message broker and scaled cross-process scenarios. Compare the original revision and candidate on equivalent disposable fixtures. | All required scenarios pass and each deliberate difference is accounted for. |
| 5. Commit | Review the final diff, including tests and generated changes. Commit the reviewed work together. | Record the commit ID, checks and any remaining limitations. |

**Behavior boundary.** Only the specified fixes below may change observable behavior. They supersede conflicting preservation notes in the architecture sections. Preserve everything else, including current behavior for unresolved policy choices. Do not mix unrelated cleanup into the change set.

## Phase 2 review notes

- New keys and event types use a conservative 2,048-byte limit after trimming. Replay lookup still accepts previously stored longer keys. No production data inventory or backfill was performed.
- Nonpositive @every intervals are rejected on writes. Existing schedules and positive subsecond intervals retain their previous execution behavior.
- Missing-parent run lists still return 200. Authentication and rate limiting remain out of scope. Malformed UUID path parameters return a single `400 VALIDATION_ERROR` JSON body (`pathUUID` returns the parse error to handlers instead of writing a response and returning `nil`).
- The API uses the shared service and repository packages. Each background process has a dedicated service subpackage. Worker and watcher share the execution repository. See the [package map](../internal/README.md).
- Manual checks on disposable PostgreSQL and message broker reproduced the original failure modes. A trigger during broker downtime completed after restart without restarting either new process. Immediate cancellation of a retry populated finished_at and cleared retry_at. Renaming an exhausted ONCE job left next_run_at null. Synthetic payload markers disappeared from logs. Invalid input cases returned 400. These checks do not replace phases 3 and 4.

## Current boundaries and decisions

| Current source | Decision and reason |
|---|---|
| [Router](../internal/router/router.go), [server](../internal/repository/repositories.go), [Echo setup](../internal/middleware/echo.go) | Split registration, middleware and dependencies. Keep a single pool per process and separate test/production middleware. |
| [Jobs](../internal/service/job.go), [runs](../internal/service/run.go), [DLQ](../internal/service/dlq.go) | These files mix binding, branching, persistence and rendering. Move complete operations vertically. Keep the HTTP contract independent of generated database types. |
| [SQLC queries](../internal/database/sqlc/queries), [transaction helpers](../internal/database/queries_tx.go), [migrations](../internal/database/migrations) | SQL already expresses concurrency and state transitions. Change only CancelRun and its regenerated bindings. Preserve all five migrations, Goose and SQLC configuration. No inline replacement SQL. |
| [Scheduler](../cmd/schedular/main.go), [relay](../cmd/relay/main.go), [watcher](../cmd/watcher/main.go), [worker](../cmd/worker/main.go) | Extract use cases from command packages. Keep process lifecycles separate because polling, publisher confirms and consumer acknowledgements have different failure semantics. |
| [API process](../cmd/api/main.go), [migration runner](../cmd/migrate/main.go) | Preserve startup, error exits, signals and shutdown. Migration remains a direct config → database → Goose operation. |
| [Configuration](../internal/config/config.go), [PostgreSQL](../internal/database/postgres.go), [poller](../internal/process/poller.go), [instance IDs](../internal/instanceid/instanceid.go) | Retain environment names, validation, defaults, service pool limits, ping, lock logging, instance labels and health settings. No shared global server or new connection. |
| [Run states](../internal/runstatus/status.go), [cron](../internal/schedule/cron.go), [messaging](../internal/messaging), [test support](../internal/testsupport/db.go) | Keep these focused packages authoritative. Reuse the registry, cron calculation, dispatch codec, topology and isolated PostgreSQL helpers. |

Use Tasker's conventions where they preserve Fishstick. Keep existing URLs, error shape, paging, logs and tracing behavior. Do not introduce auth, ownership filters, rate limits, retries, new events, an alternative task registry, frontend packages, schema changes or dependency upgrades. Record additional discoveries separately. Internal Go names may move together with every caller. Keep executable names including `schedular`, Docker targets, Compose services, environment examples and deployment behavior stable.

## Target ownership

All paths below are under `internal/`. Create packages only when their first caller moves.

| Package | Responsibilities |
|---|---|
| `router`, `router/v1` | Build Echo and register `health.go`, `job.go`, `run.go`, `dlq.go` via functions such as `registerJobRoutes`. Keep grouping and existing parameter names. |
| `middleware` | Echo recovery, production middleware and request deadlines. Keep HTTP server draining in the API command. |
| `handler` | One file per feature plus `handle.go`, `errors.go` and `handlers.go`. Decode transport values, call one service method, choose success status and serialize. |
| `model/{health,job,run,dlq}` | Feature types in the feature-named file, inputs and responses in `dto.go`. Keep job summary fields distinct from full run details. Use small predicates and pure validation. |
| `model/validation` | Shared field validation from `validate.go`, including JSON paths, ordering and custom tags. No Echo dependencies. |
| `service` | Feature files and `scheduler.go`, `relay.go`, `watcher.go`, `worker.go`. Own rules, outcome types, clocks at existing call sites, transaction scope and coordination with messaging. Split worker claim and finish into companion files if needed. |
| `repository` | Feature reads/writes plus `scheduler.go`, `outbox.go` and `transaction.go`. Bind SQLC, convert parameters and rows, preserve causes and affected-row counts. No logging or HTTP decisions. |
| `messaging` | Keep codec and message broker declarations. Add publisher and delivery adapters as their commands shrink. Keep worker execution callbacks separate from HTTP handlers. |

**Dependency direction.** Commands compose concrete dependencies through `NewX` constructors. API construction proceeds from config, logger and pool through `Repositories`, `Services`, `Handlers`, middleware and router. Build only the dependencies each background command uses. Keep the publisher interface at its consumer and the existing health callback seam. Models cannot import services, repositories or Echo. Repositories cannot import services. Messaging adapters accept callbacks or implement consumer interfaces without importing the service package.

**Example.** `registerJobRoutes` maps `POST /v1/job/create` to `JobHandler.CreateJob`. It binds `job.CreateJobPayload` and reads the trimmed key separately. `JobService.CreateJob` validates scheduling, prepares the fingerprint and coordinates `JobRepository.GetJobByCreateIdempotencyKey` and `CreateJob`. It returns a job and a created/replayed outcome. The handler selects 201 or 200. Keep `TriggerJob` in the job feature even though its implementation currently lives in `api.runs.go`. Its service writes through the run repository. Never call one handler from another.

### Rules for extracting each operation

1. Refer to the baseline contract. Move input and output types with their JSON tags, field order, pointer semantics and raw JSON. Give each endpoint an input type with `Validate()`, including empty input where appropriate. Use `…Payload` for writes and `…Query` for reads. Keep path/header metadata outside marshalled bodies. Preserve binding order and the first reported error.
2. Move SQLC argument and row conversion into the repository. Use domain records for state used by services and explicit response projections for reads. Keep null vs zero, empty array vs null, omitted keys, timestamp precision and raw payload/result bytes. Keep SQLC out of final handler and service signatures. Avoid duplicating full rows for summary queries.
3. Move the decision tree into a service method taking context and typed input. Match method names across layers where the operations coincide. Give distinct storage steps their actual names. Keep validation that needs a locked row inside the transaction.
4. Use a shared typed HTTP adapter for decode → validate → call → render only after two handlers demonstrate the same sequence. Allow endpoint-specific decoders and success selectors. Do not make every route call Echo Bind. Keep Echo-generated errors on their existing path.
5. Return typed service failures with operation-specific reasons. Map them centrally in `handler/errors.go` through constructors preserving status, exact code, message and optional details inside `error`. Field errors remain under `error.details.fields`. Keep internal causes private. Classify no rows and PostgreSQL 23505 by operation. Preserve error matching with `errors.Is/As` and existing externally logged strings. No blanket 404 translation or duplicate logging.
6. Switch the route and its direct Go callers together. Remove the old implementation in the same step. During migration the existing router can register both moved and untouched features, each route exactly once. Move the router itself after the last endpoint. No forwarding aliases, runtime flags or duplicate writes.

### Transaction contract

Build the pool-backed repositories once. A transaction factory uses `database.BeginQueries` and creates a fresh repository set from the returned transaction-bound queries. Return explicit commit and rollback controls. Keep transaction dependencies local to one call. Never mutate the shared repository set or reach for the pool during a transaction.

- Preserve each caller's isolation options, deadline parent, timeout start, commit point, deferred rollback and explicitly checked rollback errors. API writes using `beginTx` use read committed. Creation stays outside an explicit transaction. Reads retain their current snapshots.
- Complete rollback before rendering an error to a slow client. Preserve distinct begin, lookup, write, rollback and commit failures. Do not retry a commit automatically.
- Where both rows are locked, use `database.LockJobRunForUpdate` in job-then-run order. Keep run-only cancellation and job-only update locks as they are. Preserve SQL predicates, database clocks, worker ID and fencing token with each guarded write.
- Keep run and required outbox or dead-letter effects in one commit. Keep message broker publishing outside those transactions. A zero-row write may mean replay, contention, lost ownership or a benign race. The calling service decides.

## Phase 1A. Correctness fixes

The observations and measurements below come from the supplied report. Source inspection supports the mechanisms. Descriptions refer to baseline behavior. Links point to the current owners. Fix each issue before moving its owner, keeping a record of intentional differences for review.

### First priority

#### 1. Stop logging body contents

[Production Echo setup](../internal/middleware/echo.go) installs BodyDump before BodyLimit. The pinned Echo implementation reads up to 5 MiB of request data before invoking the next handler and captures response data separately. The reported 11 MB request returned 413 while the log grew by 5,243,235 bytes. A limit-order change alone still exposes accepted bodies.

- Remove the dump and its prints. Keep request metadata, the 10M limit, recovery and the existing client-facing errors.
- Use the production router. Send an accepted payload, a read returning a distinct stored marker, and oversized requests with known length and chunked delivery. Capture stdout and configured logs. Assert no marker appears, the known-length case stays 413 and no rejected request creates a job. Check body reads with a counting reader for early rejection. Run concurrent requests to compare allocation and log growth.
- Review existing log exposure separately. Removing the middleware leaves historical logs untouched.

#### 2. Recover relay and worker after message broker loss

[Relay](../cmd/relay/main.go) creates one publisher and repeatedly uses the same closed channel. [Worker](../cmd/worker/main.go) returns nil on unexpected consumer closure. A failure-only supervisor cannot recover both processes.

- Prefer in-process session recovery for both binaries. Recreate connection, channel, topology and publisher confirms or consumer registration after unexpected closure. Use cancellable capped backoff with jitter. Close failed sessions and discard their confirmation streams. Keep normal signal shutdown successful. Preserve startup configuration failures.
- Stop claiming new rows while disconnected. Keep unconfirmed publishes eligible for retry through existing release or lease expiry. Never mark an uncertain publish successful. Preserve the possibility of duplicate delivery, worker fencing and settlement on the original channel. Avoid overlapping consumers when a handler is still finishing.
- In an isolated E2E project stop only message broker while idle, during publish and during execution. Trigger while down and restore the broker twice without restarting either binary. Verify the original pending work and a fresh trigger both complete. Bound the wait using configured reconnect, claim TTL and outbox retry delays. Check for stale confirmations, duplicate terminal effects and hot retry loops. Send shutdown during backoff and verify prompt exit. A six-second sleep alone cannot prove recovery.

#### 3. Make immediate cancellation terminal

[CancelRun](../internal/database/sqlc/queries/job_runs.sql) changes status and cancellation fields without setting finished_at or clearing retry_at. The report found 115 of 119 cancelled rows missing finished_at.

- In the same guarded update, set finished_at to the cancellation timestamp and clear retry_at for QUEUED and RETRY_WAIT. Preserve RUNNING → CANCEL_REQUESTED without setting a terminal time. Keep status guards, reason handling, response mapping and existing lock scope.
- Regenerate with `sqlc generate -f internal/database/sqlc/sqlc.yaml`. Test returned JSON and stored timestamps for each source state, repeated cancellation, competing callers and worker completion. Ensure cancelled retries cannot execute. Verify the SQL drift test still passes.
- Handle historical rows separately. First measure affected rows and available timestamps. Do not silently backfill during a code refactor.

### Additional fixes

| Issue and owner | Proposed change | Regression evidence |
|---|---|---|
| Blank cron in [schedule validation](../internal/model/job/schedule.go) | Reject a supplied non-null expression for MANUAL and ONCE, including empty and whitespace strings. The schema requires SQL NULL. Check merged updates too. | Create and update both types with omitted, null, blank and nonblank values. Invalid input returns 400 before persistence. Preserve legitimate schedule transitions. |
| NUL in [job inputs](../internal/service/job.go) and [cancel reason](../internal/service/run.go) | Validate decoded text and nested JSON keys and values for U+0000. Preserve raw payload bytes and the existing request fingerprint. | Exercise name, nested payload, object key, update and reason. Distinguish a decoded NUL from the literal characters `\\u0000`. Require 400 and unchanged rows for invalid cases. |
| Oversized indexed strings in [schema](../internal/database/migrations/00001_initial_schema.sql) | Define explicit byte budgets for trimmed keys and event types after checking existing data and composite indexes. Apply consistently to create, trigger and update. Decide how to support historical long-key replays before enforcement. | Reproduce with incompressible 2,800-byte keys and 3,000-byte event types. Test multibyte strings and each boundary ±1 byte. Reject invalid inputs with 400 and no partial writes. Keep valid key conflicts at 409. The observed sizes are examples, not proposed limits. |
| Exhausted ONCE edits in [updateJob](../internal/service/job.go) | When an existing ONCE has null next_run_at and no schedule changes, preserve both the historical scheduled_at and null next_run_at. Retain busy checks and future validation for explicit rescheduling. | Use the actual POST /v1/job/update/:job_id route. Exhaust a job, rename it, edit payload, poll again and assert no new run or dispatch. Then explicitly reschedule and verify one new occurrence. Cover pending ONCE and transitions to MANUAL/CRON. |
| Trailing JSON in create, update and cancel | Require EOF after one JSON value, allowing whitespace. Keep empty cancellation valid and retain existing content-type and body-limit handling. | Exercise concatenated objects, trailing junk, whitespace, empty bodies and oversize inputs. Require 400 for trailing data with no side effects. |
| Nonpositive intervals in [cron parsing](../internal/schedule/cron.go) | Check the original @every duration before robfig floors it to one second. Reject zero and negative durations at write time. Decide separately whether positive subsecond intervals remain supported. Inventory stored schedules before changing scheduler parsing. | Test zero, negative, subsecond, valid positive, five-field and descriptor inputs. Confirm existing invalid rows cannot stall valid jobs or repeatedly flood logs after rollout. |
| Subsecond relay locks in [config](../internal/config/config.go) | Reject TTLs below one second and whole-second values outside the positive int32 range used by the relay. Document fractional rounding. | Test 999ms, 1s, fractional seconds and overflow. Verify two relays cannot immediately reclaim the same newly locked row. This finding was from code inspection only. |

### Policy decisions for review

- **Missing parent.** The [job runs list](../internal/service/run.go) queries runs directly. Keep 200 with an empty list unless the API contract changes. If choosing 404, distinguish an existing job with no runs, an exhausted cursor and a missing job. Test query order and pagination errors.
- **Authentication and rate limits.** Treat access control and admission limits as a separate design. Establish deployment exposure, client identities, compatibility, quotas and health endpoint policy before adding middleware.

### Stress cases for phase 4

Repeat the reported 50 concurrent triggers and 30 concurrent creates with matching and conflicting bodies. Verify one resource per key and correct conflict responses. Exercise delayed retries through final failure and OPEN DLQ, cancellation before heartbeat, worker death with remaining and exhausted attempts, and expired cancellation after worker restart. Run three schedulers against 20 simultaneous ONCE jobs and verify exactly 20 occurrences, 20 dispatch records and cleared next_run_at values. Keep JOB_BUSY, immutable snapshots, DLQ filters and cursor validation in the release checks.

## Phase 1B. Architecture changes

Move health end to end, then the two DLQ endpoints, remaining reads, writes and processes. Defer test-file moves and test-only callers to phase 3. Use the following baseline checklist for later comparison.

### 0. Baseline comparison checklist

- Inventory the actual method/path pairs from Echo in both router modes against the tables below. Exercise the real router with `httptest`. Preserve production CORS, recovery, request metadata logging, request IDs, security headers, 10M limit and timeout ordering. Test mode retains recovery and the deadline. Check the 15-second default and nonpositive timeout behavior.
- Add missing cases to `test/api` using the existing isolated schema helpers. Record raw status, headers, body and resulting job, run, outbox and DLQ rows. Compare fixed values exactly. For generated IDs and timestamps compare version, relationships, order and persisted values. Replay keys created by the baseline against the candidate using the same disposable data.
- Characterize malformed path UUIDs carefully. In `server.go`, `pathUUID` returns the response write error, which can be nil after writing 400. Check subsequent writes, database effects and recovery in each affected route before changing control flow. Keep any correction separate.
- Add targeted tests for uncovered cases listed below in phases 3 and 4. Establish passing database and scaled pipeline runs on the baseline. If baseline fails, record the failure and isolate it before relying on that check.

### 1. Prove the read path

Move each row in order. Retain the existing router as the registration point during this pass. All paths have the `/v1` prefix.

| GET path | Target method | Contract and focused check |
|---|---|---|
| `/health/db` | `HealthService.DatabaseHealth` | Per-request SELECT 1, three-second child context, no-store, nil/error/non-1 → 503. Run `TestDatabaseHealth` and its request-context test. |
| `/dlq`, `/dlq/:run_id` | `ListDeadLetters`, `GetDeadLetter` | Preserve filter order, trimming, timestamp/UUID raw URL-base64 cursor and lookup errors. Exercise equal timestamps and invalid cursors in `TestDeadLetterListGetFiltersAndPagination`. |
| `/list_runs` | `ListRuns` | Keep job/status filters and rejection of removed SCHEDULED status. Run `TestListRuns` cases. |
| `/job/:job_id/runs`, `/job/:job_id/run/:run_id` | `ListJobRuns`, `GetJobRun` | Preserve job scoping, mismatched IDs and empty pages. Run `TestListAndGetJobRunsPostgresIntegration`. |
| `/job/list` | `ListJobs` | Preserve latest-run projection, no-run results, UUID ordering and filters. Run `TestListJobs` and `TestParseListCursor` cases. |
| `/job/get/:job_id` | `GetJob` | Preserve ordered job, latest summary and counts reads with distinct errors, optional latest run and initialized counts map. Run `TestAllEndpointsPostgresIntegration` and a no-runs case. |

Extract UUID pagination from `server.go` and `api.jobs.go` only for matching callers. Preserve limit defaults, maximum 100, limit+1 fetch, last returned ID and absent next cursor. Keep DLQ pagination separate. Move `values.go` helpers to their actual consumers. Introduce shared validation and error rendering as used, preserving the old helpers only for remaining callers.

### 2. Move the four writes

Each row is a separate pass. All methods are POST under `/v1`.

| Path | Service and invariants | Focused checks |
|---|---|---|
| `/job/create` | `CreateJob` preserves bind, validate, trim name/event type, compute next run, normalize payload, then optional key lookup. Hash the trimmed request struct with the original JSON field order and omission rules before applying storage defaults. Keep lookup after unique races, missing stored hash acceptance and 201/200/409 distinctions. | Run schedule, validation and all-endpoint tests. Add fixed fingerprint fixtures, omitted vs explicit defaults, concurrent duplicate keys and historical null hashes. |
| `/job/update/:job_id` | `UpdateJob` locks the job, checks busy state, merges the patch, recomputes schedule, updates, rereads and commits. Preserve `OptionalTime` absent/null/value semantics, ONCE-to-CRON clearing, manual timezone validation and expired/missing lease cases. | Run merge, update, concurrent update/trigger, claim-before-update and update-before-claim tests. Check rollback leaves the original job intact. |
| `/job/trigger/:job_id` | `TriggerJob` checks the required key before rejecting any body byte. Keep hash of `{}`, two UUIDv7 allocations and `ManualJobRunWithOutbox`. On no rows use the same scoped lookup and checked rollback. Missing stored hash conflicts. Fresh and replay both return 202. Preserve missing job 404. | Run trigger tests. Add whitespace body, concurrent replay, null hash and rollback-failure cases where reproducible. Assert one run and one matching dispatch. |
| `/cancel_run/:run_id` | `CancelRun` accepts EOF, trims reason, samples UTC before locking the run. Preserve immediate and already-requested 200, cooperative 202, terminal 409 with status, unsupported and missing branches. | Run cancel tests including `TestCancelLookupErrorReleasesConnectionBeforeResponse`. Move `status.go` with its SQL drift test and verify its relative query path. |

Move the pure parts of `schedule.go` and `optional_json.go` to the job model. Keep `internal/schedule.NextCron` shared. Split `idempotency.go` between header parsing, service hashing/replay decisions and repository lookups. Keep `pgerrors.go` classification in the repository. Eliminate transaction-aware rendering from `http_helpers.go` once no handler owns transactions.

### 3. Finish API wiring

Move `NewRouter`, `NewRouterWithTxTimeout` and `NewTestRouter` responsibilities to `router`. Inject the completed handler set into v1 registration. Update `cmd/api`, `test/api` and direct callers of validation, merge, schedule, health and pagination helpers in the same passes as their definitions. Retain tests that exercise raw HTTP independently of the new DTOs. Move the API README to the new entry point and remove the empty old package.

Check the startup database probe, server timeouts, plain-text draining 503, ten-second shutdown grace and pool closure after request drain. Use an in-flight request held by a database lock and a second request during drain. Confirm signal cancellation does not cancel the in-flight transaction. Run the entire API suite in both the baseline and final wiring and compare the route inventory.

### 4. Scheduler

Move `processDueJobs` and `createOccurrence` into `SchedulerService`. Keep the command's config, logging, signal wiring and `process.RunPoller`. Put due selection, savepoint commands and occurrence writes in the scheduler repository.

1. Keep one UTC batch clock, read-committed transaction, batch limit and SKIP LOCKED selection.
2. Begin a savepoint per occurrence. Preserve the previous due timestamp as scheduled time. Clear exhausted ONCE schedules and calculate CRON from the batch clock in the configured timezone.
3. Preserve the scheduled run insert, lookup of the actual persisted run ID, dispatch insert and schedule advance in order. Keep duplicate occurrence handling.
4. Preserve rollback to savepoint and release on individual failure, transaction-wide failure handling, partial counts and joined errors.

Run `TestProcessDueJobs` and `TestCreateOccurrence` cases, including invalid and valid jobs in the same batch, duplicate occurrence, rollback, timezones and competing locks. Verify the three-replica E2E schedule case.

### 5. Relay

Move `processBatch` and `backoff` into `RelayService`, claim/release/complete into `OutboxRepository`, and the message broker publisher into `messaging`. Keep the current ticker, session-specific connection/channel ownership and confirmation setup. Preserve durable direct topology, mandatory persistent messages, serial confirmations and unchanged stored message bytes.

Keep separate database deadlines for claim, release and completion. Publish with the original parent context. Preserve claim TTL, attempt-based backoff capped at five minutes, exact persisted failure text, continuation after successful release, release-error early exit and lost completion claim checks. A publish can succeed before completion fails. Keep redelivery possible.

Run relay retry and pool-wait tests. Add cases for lost ownership, partial batch success, closed/negative confirmation and cancellation. Exercise real message broker confirms in the pipeline.

### 6. Watcher

Move `processBatch` and `recoverExpiredRun` into `WatcherService`. List expired IDs with the existing deadline. Open a separate timed transaction for each ID. Lock job then run and recheck eligibility. Preserve missing, changed and zero-row outcomes, recovered count and joined errors. For eligible rows commit retry with dispatch or final failure with the DLQ entry. Keep poller readiness at `/healthz`, its two-second ping, serial ticks and shutdown behavior for both watcher and scheduler.

Run the expired retry, final attempt, concurrent watcher and pool-wait cases. Verify a renewed lease cannot be recovered from a stale candidate list. Keep watcher recovery separate from the worker's redelivery path.

### 7. Worker

Use four extraction steps in this order. Keep `cmd/worker` responsible for config, signals, connections, consumer settings and development handler registration.

| Move | Behavior to retain | Proof |
|---|---|---|
| Claim and redelivery | Timed job-before-run lock, incrementing fence, reread after missed claim, waits for due time or active lease, expired cancellation, expired failure and loop. Preserve missing-run outcome. | Redelivery wait, expired cancellation and exhausted lease tests. Check stale owners cannot complete. |
| Finish | Lock again. Cancellation takes precedence. Success can fall back to cancellation. Failure tries retry, permanent failure, then cancellation on rejected writes. Guard by owner/token and check affected rows. Preserve null results, failure text and atomic retry event or DLQ row. | Success, exhaustion and fencing tests. Force dispatch or DLQ insertion failure in an isolated schema and verify rollback. |
| Execute | Keep the snapshot fields, handler timeout, heartbeat ticker, ownership loss, cancellation reread, shutdown grace and background finish context. Never hold the claim transaction across handler execution. | Exercise heartbeat rejection, cancellation during work, timeout and shutdown while the handler is active. Check the resulting state and attempt count. |
| Consume | Preserve single-consumer settings, JSON `run_id` codec and nil UUID rejection. Match the event snapshot before wildcard fallback. Malformed deliveries Nack without requeue, missing or processed runs Ack, processing errors Nack with requeue. Preserve settlement error logging. | Check each settlement with a disposable broker, including duplicate delivery and missing run. Run manual and parallel-worker E2E cases. |

### 8. Remove migration scaffolding and audit

- Keep command configuration and lifecycle tests at their entry points. Move white-box use-case tests beside the extracted services and preserve assertions. Resolve the two `TestBatchPoolWaitDeadline` names by qualifying them with Relay and Watcher before they share a package. Check for other test helper collisions. Keep the SQL status writer and cancellation drift checks active.
- Review [CI](../.github/workflows/ci.yml) package selection. Its explicit database list covers API, database and schedular. Verify relocated tests run with a required database and retain coverage collection for moved scheduler logic. Run worker, watcher, relay and runstatus explicitly if they remain outside the CI lists. Keep E2E separate.
- Update internal and command READMEs, package comments and stale path references in this plan. Cross-check [state machines](state-machines.md), [cancellation](cancellation.md) and [DLQ](dlq-api.md) against baseline behavior. Preserve historical [E2E results](e2e-results.md). Leave tooling, local skills, lockfiles and infrastructure alone.
- Inspect imports and the final diff. No Echo in service, repository or models. No SQLC in HTTP handlers or commands' business logic. No service imports in repositories. No residual `internal/api` imports, forwarding methods, duplicated routes or parallel implementations.

## Phase 2. Review checkpoint

Stop after the production build. Include untracked files in the review inventory. Summarize the old and new package map, each fixed failure and any decisions still needed about limits, existing data and compatibility. Leave all work uncommitted for review. Existing test imports may still reference moved packages until phase 3.

## Phase 3. Unit tests and static checks

From the repository root, update direct test callers and move white-box tests as specified above. Add validation, decoding, outcome mapping, cron, config, backoff and session lifecycle cases. Use the Go toolchain in `go.mod`. Confirm expected test names actually run after moves. Run focused cases first, then the suite with external services disabled.

```sh
git diff --check
go build ./...
go vet ./...
env -u TEST_DATABASE_URL -u TEST_REQUIRE_DATABASE -u API_URL -u E2E_DATABASE_URL go test -race -count=1 ./...
```

## Phase 4. Integration and E2E tests

Set `TEST_DATABASE_URL` to a disposable PostgreSQL instance and require the real tests. Inspect skips. Repeat concurrency cases with `-count=10` after lock or transaction moves.

```sh
TEST_REQUIRE_DATABASE=true go test -v -race -count=1 -timeout 10m ./internal/... ./cmd/... ./test/api ./test/config ./test/database ./test/runstatus
```

Run the existing scaled [Compose E2E workflow](../.docker/README.md) on an isolated CI runner against the baseline and reviewed candidate. The base Compose file publishes host ports without loopback restrictions. For local runs use a temporary Compose override restricting every published port to 127.0.0.1. Keep the tracked files unchanged. Match CI's three schedulers, nine workers, E2E profile and exit code from the e2e runner. Confirm `API_URL` and `E2E_DATABASE_URL` are set there. Database-required mode alone cannot prevent E2E skips.

Compare manual completion, exactly one scheduled occurrence, replica contention, parallel workers and sustained triggers with the same load settings. Inspect persisted attempts, snapshots, ownership, outbox counts and DLQ entries. Compare outcomes and ordering guarantees, allowing generated values and elapsed times to vary. Exercise a baseline-produced pending dispatch with the new worker and a new dispatch with the baseline worker before mixed-version rollout.

If any unexplained difference appears, save the failing case, compare it against the original revision, correct the issue and repeat the affected checks before committing.

## Phase 5. Final commit and rollback

Verify all 12 routes and six binaries, inspect the complete diff for unintended changes and confirm required suites ran without unexpected skips. Stage only the reviewed implementation, generated bindings, tests and documentation. Inspect the staged diff and run `git diff --cached --check`. Make one commit and report its ID and verification results. Do not push.

For rollback, redeploy the previous binaries or revert the final commit. No migration reversal, queue purge or data reset is required. Previously written cancellation timestamps remain in the database.
