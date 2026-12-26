package watcher_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/fishstick/internal/runstatus"
	"github.com/fishstick/internal/service/watcher"
	"github.com/fishstick/internal/testsupport"
	"github.com/google/uuid"
)

type runSnapshot struct {
	status         string
	workerID       sql.NullString
	leaseExpiresAt sql.NullTime
	retryAt        sql.NullTime
	finishedAt     sql.NullTime
	cancelledAt    sql.NullTime
	lastError      sql.NullString
}

func insertTestJob(t *testing.T, ctx context.Context, db *sql.DB, name string) uuid.UUID {
	t.Helper()
	jobID := uuid.New()
	_, err := db.ExecContext(ctx, `
		INSERT INTO jobs (id, name, event_type, payload, schedule_type, max_attempts, retry_delay_seconds, timeout_seconds)
		VALUES ($1, $2, 'test.event', '{}'::jsonb, 'MANUAL', 3, 15, 60)
	`, jobID, name)
	if err != nil {
		t.Fatalf("insert job %s: %v", name, err)
	}
	return jobID
}

func insertTestRun(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	jobID uuid.UUID,
	scheduledFor time.Time,
	status string,
	attemptCount, maxAttempts int,
	leaseExpiresAt time.Time,
) uuid.UUID {
	t.Helper()
	runID := uuid.New()
	_, err := db.ExecContext(ctx, `
		INSERT INTO job_runs (
			id, job_id, scheduled_for, trigger_source,
			event_type_snapshot, payload_snapshot,
			timeout_seconds, retry_delay_seconds,
			status, attempt_count, max_attempts,
			worker_id, fencing_token, lease_expires_at
		)
		VALUES ($1, $2, $3, 'SCHEDULED', 'test.event', '{}'::jsonb, 60, 15, $4, $5, $6, 'worker-1', 1, $7)
	`, runID, jobID, scheduledFor, status, attemptCount, maxAttempts, leaseExpiresAt)
	if err != nil {
		t.Fatalf("insert run (status=%s): %v", status, err)
	}
	return runID
}

func loadRunSnapshot(t *testing.T, ctx context.Context, db *sql.DB, runID uuid.UUID) runSnapshot {
	t.Helper()
	var s runSnapshot
	err := db.QueryRowContext(ctx, `
		SELECT status, worker_id, lease_expires_at, retry_at, finished_at, cancelled_at, last_error
		FROM job_runs
		WHERE id = $1
	`, runID).Scan(
		&s.status,
		&s.workerID,
		&s.leaseExpiresAt,
		&s.retryAt,
		&s.finishedAt,
		&s.cancelledAt,
		&s.lastError,
	)
	if err != nil {
		t.Fatalf("load run %s: %v", runID, err)
	}
	return s
}

func TestProcessBatchRecoversExpiredLeases(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "watcher", nil)
	ctx := context.Background()
	now := time.Now().UTC()
	expired := now.Add(-time.Minute)
	active := now.Add(time.Minute)

	jobID := insertTestJob(t, ctx, db, "watcher-recovery-job")

	retryRunID := insertTestRun(t, ctx, db, jobID, now.Add(-4*time.Minute), runstatus.Running, 1, 3, expired)
	failRunID := insertTestRun(t, ctx, db, jobID, now.Add(-3*time.Minute), runstatus.Running, 3, 3, expired)
	cancelRunID := insertTestRun(t, ctx, db, jobID, now.Add(-2*time.Minute), runstatus.CancelRequested, 1, 3, expired)
	activeRunID := insertTestRun(t, ctx, db, jobID, now.Add(-1*time.Minute), runstatus.Running, 1, 3, active)

	svc := watcher.NewService(db, 5*time.Second)
	recovered, err := svc.ProcessBatch(ctx, 10)
	if err != nil {
		t.Fatalf("ProcessBatch returned error: %v", err)
	}
	if recovered != 3 {
		t.Fatalf("expected 3 recovered runs, got %d", recovered)
	}

	// Expired RUNNING with attempt_count < max_attempts -> RETRY_WAIT + JOB_DISPATCH outbox event.
	retryRun := loadRunSnapshot(t, ctx, db, retryRunID)
	if retryRun.status != runstatus.RetryWait {
		t.Errorf("retry run status = %q, want %q", retryRun.status, runstatus.RetryWait)
	}
	if retryRun.workerID.Valid {
		t.Errorf("retry run worker_id = %q, want NULL", retryRun.workerID.String)
	}
	if retryRun.leaseExpiresAt.Valid {
		t.Errorf("retry run lease_expires_at = %v, want NULL", retryRun.leaseExpiresAt.Time)
	}
	if !retryRun.retryAt.Valid {
		t.Error("retry run retry_at is NULL, want non-NULL")
	}

	var outboxCount int
	var eventKind, outboxStatus string
	err = db.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(MIN(event_kind), ''), COALESCE(MIN(status), '')
		FROM outbox_events
		WHERE run_id = $1
	`, retryRunID).Scan(&outboxCount, &eventKind, &outboxStatus)
	if err != nil {
		t.Fatalf("query outbox_events for retry run: %v", err)
	}
	if outboxCount != 1 {
		t.Errorf("retry run outbox count = %d, want 1", outboxCount)
	}
	if eventKind != "JOB_DISPATCH" {
		t.Errorf("retry run outbox event_kind = %q, want JOB_DISPATCH", eventKind)
	}
	if outboxStatus != "PENDING" {
		t.Errorf("retry run outbox status = %q, want PENDING", outboxStatus)
	}

	// Expired RUNNING with attempt_count >= max_attempts -> FAILED + dead_letter_jobs row.
	failRun := loadRunSnapshot(t, ctx, db, failRunID)
	if failRun.status != runstatus.Failed {
		t.Errorf("fail run status = %q, want %q", failRun.status, runstatus.Failed)
	}
	if failRun.workerID.Valid {
		t.Errorf("fail run worker_id = %q, want NULL", failRun.workerID.String)
	}
	if failRun.leaseExpiresAt.Valid {
		t.Errorf("fail run lease_expires_at = %v, want NULL", failRun.leaseExpiresAt.Time)
	}
	if !failRun.finishedAt.Valid {
		t.Error("fail run finished_at is NULL, want non-NULL")
	}

	var dlqReason string
	var dlqAttempts int
	err = db.QueryRowContext(ctx, `
		SELECT failure_reason, attempt_count
		FROM dead_letter_jobs
		WHERE run_id = $1
	`, failRunID).Scan(&dlqReason, &dlqAttempts)
	if err != nil {
		t.Fatalf("query dead_letter_jobs for fail run: %v", err)
	}
	if dlqReason != "MAX_ATTEMPTS_EXCEEDED" {
		t.Errorf("dead letter failure_reason = %q, want MAX_ATTEMPTS_EXCEEDED", dlqReason)
	}
	if dlqAttempts != 3 {
		t.Errorf("dead letter attempt_count = %d, want 3", dlqAttempts)
	}

	// Expired CANCEL_REQUESTED -> CANCELLED.
	cancelRun := loadRunSnapshot(t, ctx, db, cancelRunID)
	if cancelRun.status != runstatus.Cancelled {
		t.Errorf("cancel run status = %q, want %q", cancelRun.status, runstatus.Cancelled)
	}
	if cancelRun.workerID.Valid {
		t.Errorf("cancel run worker_id = %q, want NULL", cancelRun.workerID.String)
	}
	if cancelRun.leaseExpiresAt.Valid {
		t.Errorf("cancel run lease_expires_at = %v, want NULL", cancelRun.leaseExpiresAt.Time)
	}
	if !cancelRun.finishedAt.Valid || !cancelRun.cancelledAt.Valid {
		t.Error("cancel run finished_at and cancelled_at must be non-NULL")
	}

	// Non-expired RUNNING -> stays RUNNING.
	activeRun := loadRunSnapshot(t, ctx, db, activeRunID)
	if activeRun.status != runstatus.Running {
		t.Errorf("active run status = %q, want %q", activeRun.status, runstatus.Running)
	}
	if !activeRun.workerID.Valid || activeRun.workerID.String != "worker-1" {
		t.Errorf("active run worker_id = %v, want worker-1", activeRun.workerID)
	}
	if !activeRun.leaseExpiresAt.Valid {
		t.Error("active run lease_expires_at is NULL, want non-NULL")
	}

	// Ensure no unexpected outbox or DLQ rows were created for the other runs.
	var otherOutbox int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM outbox_events WHERE run_id <> $1
	`, retryRunID).Scan(&otherOutbox); err != nil {
		t.Fatalf("query other outbox_events: %v", err)
	}
	if otherOutbox != 0 {
		t.Errorf("unexpected outbox rows for other runs: %d", otherOutbox)
	}
	var otherDLQ int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM dead_letter_jobs WHERE run_id <> $1
	`, failRunID).Scan(&otherDLQ); err != nil {
		t.Fatalf("query other dead_letter_jobs: %v", err)
	}
	if otherDLQ != 0 {
		t.Errorf("unexpected dead_letter_jobs rows for other runs: %d", otherDLQ)
	}
}
