-- +goose Up
-- Partial index matching ClaimNextDispatch's predicate and ordering so workers
-- skip historical PUBLISHED rows and other event kinds under high queue churn.
CREATE INDEX outbox_events_dispatch_ready_idx
    ON outbox_events (available_at, created_at, id)
    WHERE event_kind = 'JOB_DISPATCH' AND status IN ('PENDING', 'INFLIGHT');

-- +goose Down
DROP INDEX IF EXISTS outbox_events_dispatch_ready_idx;
