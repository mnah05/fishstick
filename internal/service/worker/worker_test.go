package worker_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/fishstick/internal/model/execution"
	"github.com/fishstick/internal/runstatus"
	"github.com/fishstick/internal/service/worker"
	"github.com/fishstick/internal/testsupport"
	"github.com/google/uuid"
)

func newTestService(db *sql.DB, handlers map[string]worker.Handler) *worker.Service {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	settings := worker.Settings{
		WorkerID:      "worker-test",
		Lease:         5 * time.Second,
		Heartbeat:     500 * time.Millisecond,
		ShutdownGrace: 2 * time.Second,
		TxTimeout:     5 * time.Second,
	}
	return worker.NewService(db, logger, settings, handlers)
}

func seedQueuedRun(t *testing.T, ctx context.Context, db *sql.DB, eventType string, maxAttempts, retryDelaySeconds int) (uuid.UUID, uuid.UUID) {
	t.Helper()
	jobID := uuid.New()
	runID := uuid.New()
	if _, err := db.ExecContext(ctx, `
		INSERT INTO jobs (id, name, event_type, payload, schedule_type, max_attempts, retry_delay_seconds)
		VALUES ($1, $2, $3, '{}'::jsonb, 'MANUAL', $4, $5)
	`, jobID, "test-job", eventType, maxAttempts, retryDelaySeconds); err != nil {
		t.Fatalf("insert job: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO job_runs (
			id, job_id, scheduled_for, trigger_source,
			trigger_idempotency_key, trigger_request_hash,
			event_type_snapshot, payload_snapshot,
			status, attempt_count, max_attempts, retry_delay_seconds
		)
		VALUES ($1, $2, CURRENT_TIMESTAMP, 'MANUAL', $3, $4, $5, '{}'::jsonb, 'QUEUED', 0, $6, $7)
	`, runID, jobID, "idem-"+runID.String(), "hash-"+runID.String(), eventType, maxAttempts, retryDelaySeconds); err != nil {
		t.Fatalf("insert job_run: %v", err)
	}
	return jobID, runID
}

func TestHandleDispatchSucceeds(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "worker", nil)
	ctx := context.Background()
	_, runID := seedQueuedRun(t, ctx, db, "test.succeed", 3, 0)

	svc := newTestService(db, map[string]worker.Handler{
		"test.succeed": func(context.Context, execution.Run) ([]byte, error) {
			return []byte(`{"ok":true}`), nil
		},
	})

	if err := svc.HandleDispatch(ctx, runID); err != nil {
		t.Fatalf("HandleDispatch: %v", err)
	}

	var status string
	var attemptCount int
	var fencingToken int64
	var result []byte
	if err := db.QueryRowContext(ctx, `
		SELECT status, attempt_count, fencing_token, result
		FROM job_runs WHERE id = $1
	`, runID).Scan(&status, &attemptCount, &fencingToken, &result); err != nil {
		t.Fatalf("query job_run: %v", err)
	}
	if status != runstatus.Succeeded {
		t.Fatalf("status = %q, want %q", status, runstatus.Succeeded)
	}
	if attemptCount != 1 {
		t.Fatalf("attempt_count = %d, want 1", attemptCount)
	}
	if fencingToken != 1 {
		t.Fatalf("fencing_token = %d, want 1", fencingToken)
	}
	var got, want map[string]any
	if err := json.Unmarshal(result, &got); err != nil {
		t.Fatalf("unmarshal result %q: %v", result, err)
	}
	if err := json.Unmarshal([]byte(`{"ok":true}`), &want); err != nil {
		t.Fatalf("unmarshal expected result: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("result = %v, want %v", got, want)
	}
}

func TestHandleDispatchRetriesThenDeadLetters(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "worker", nil)
	ctx := context.Background()
	_, runID := seedQueuedRun(t, ctx, db, "test.fail", 2, 0)

	svc := newTestService(db, map[string]worker.Handler{
		"test.fail": func(context.Context, execution.Run) ([]byte, error) {
			return nil, errors.New("boom")
		},
	})

	if err := svc.HandleDispatch(ctx, runID); err != nil {
		t.Fatalf("first HandleDispatch: %v", err)
	}

	var status string
	var attemptCount int
	var lastError sql.NullString
	if err := db.QueryRowContext(ctx, `
		SELECT status, attempt_count, last_error
		FROM job_runs WHERE id = $1
	`, runID).Scan(&status, &attemptCount, &lastError); err != nil {
		t.Fatalf("query job_run after first attempt: %v", err)
	}
	if status != runstatus.RetryWait {
		t.Fatalf("status after first attempt = %q, want %q", status, runstatus.RetryWait)
	}
	if attemptCount != 1 {
		t.Fatalf("attempt_count after first attempt = %d, want 1", attemptCount)
	}
	if !lastError.Valid || lastError.String != "boom" {
		t.Fatalf("last_error after first attempt = %v, want %q", lastError, "boom")
	}

	var outboxCount int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM outbox_events
		WHERE run_id = $1 AND event_kind = 'JOB_DISPATCH'
	`, runID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox_events: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("outbox JOB_DISPATCH count = %d, want 1", outboxCount)
	}

	if err := svc.HandleDispatch(ctx, runID); err != nil {
		t.Fatalf("second HandleDispatch: %v", err)
	}

	if err := db.QueryRowContext(ctx, `
		SELECT status, attempt_count
		FROM job_runs WHERE id = $1
	`, runID).Scan(&status, &attemptCount); err != nil {
		t.Fatalf("query job_run after second attempt: %v", err)
	}
	if status != runstatus.Failed {
		t.Fatalf("status after second attempt = %q, want %q", status, runstatus.Failed)
	}
	if attemptCount != 2 {
		t.Fatalf("attempt_count after second attempt = %d, want 2", attemptCount)
	}

	var dlqCount int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM dead_letter_jobs WHERE run_id = $1
	`, runID).Scan(&dlqCount); err != nil {
		t.Fatalf("count dead_letter_jobs: %v", err)
	}
	if dlqCount != 1 {
		t.Fatalf("dead_letter_jobs count = %d, want 1", dlqCount)
	}
}

func TestHandleDispatchMissingRunReturnsNil(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "worker", nil)
	svc := newTestService(db, nil)

	if err := svc.HandleDispatch(context.Background(), uuid.New()); err != nil {
		t.Fatalf("HandleDispatch missing run = %v, want nil", err)
	}
}
