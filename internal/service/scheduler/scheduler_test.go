package scheduler_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/fishstick/internal/service/scheduler"
	"github.com/fishstick/internal/testsupport"
	"github.com/google/uuid"
)

func insertOnceJob(t *testing.T, ctx context.Context, db *sql.DB, name string, dueAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := db.ExecContext(ctx, `
		INSERT INTO jobs (id, name, event_type, payload, schedule_type, scheduled_at, timezone, next_run_at)
		VALUES ($1, $2, 'email.send', '{"to":"a@example.com"}'::jsonb, 'ONCE', $3, 'UTC', $3)
	`, id, name, dueAt)
	if err != nil {
		t.Fatalf("insert ONCE job %q: %v", name, err)
	}
	return id
}

func insertCronJob(t *testing.T, ctx context.Context, db *sql.DB, name, expr string, dueAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := db.ExecContext(ctx, `
		INSERT INTO jobs (id, name, event_type, payload, schedule_type, cron_expression, timezone, next_run_at)
		VALUES ($1, $2, 'report.generate', '{"kind":"daily"}'::jsonb, 'CRON', $3, 'UTC', $4)
	`, id, name, expr, dueAt)
	if err != nil {
		t.Fatalf("insert CRON job %q: %v", name, err)
	}
	return id
}

func queryJobNextRun(t *testing.T, ctx context.Context, db *sql.DB, jobID uuid.UUID) sql.NullTime {
	t.Helper()
	var next sql.NullTime
	if err := db.QueryRowContext(ctx, `SELECT next_run_at FROM jobs WHERE id = $1`, jobID).Scan(&next); err != nil {
		t.Fatalf("query next_run_at for job %s: %v", jobID, err)
	}
	return next
}

func countJobRuns(t *testing.T, ctx context.Context, db *sql.DB, jobID uuid.UUID) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM job_runs
		WHERE job_id = $1 AND trigger_source = 'SCHEDULED' AND status = 'QUEUED'
	`, jobID).Scan(&n); err != nil {
		t.Fatalf("count scheduled runs for job %s: %v", jobID, err)
	}
	return n
}

func countTotalJobRuns(t *testing.T, ctx context.Context, db *sql.DB, jobID uuid.UUID) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_runs WHERE job_id = $1`, jobID).Scan(&n); err != nil {
		t.Fatalf("count total runs for job %s: %v", jobID, err)
	}
	return n
}

func countDispatchOutbox(t *testing.T, ctx context.Context, db *sql.DB, jobID uuid.UUID) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM outbox_events o
		JOIN job_runs r ON r.id = o.run_id
		WHERE r.job_id = $1 AND o.event_kind = 'JOB_DISPATCH'
	`, jobID).Scan(&n); err != nil {
		t.Fatalf("count dispatch outbox for job %s: %v", jobID, err)
	}
	return n
}

func TestProcessDueJobsOnceAndCron(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "scheduler", nil)
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 19, 0, 0, 0, time.UTC)
	past := now.Add(-10 * time.Minute)

	onceID := insertOnceJob(t, ctx, db, "once-due", past)
	cronID := insertCronJob(t, ctx, db, "cron-due", "*/5 * * * *", past)

	svc := scheduler.NewService(db)
	count, err := svc.ProcessDueJobs(ctx, 10, now)
	if err != nil {
		t.Fatalf("ProcessDueJobs returned error: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 processed jobs, got %d", count)
	}

	if next := queryJobNextRun(t, ctx, db, onceID); next.Valid {
		t.Fatalf("expected ONCE job next_run_at to be NULL, got %v", next.Time)
	}
	if n := countJobRuns(t, ctx, db, onceID); n != 1 {
		t.Fatalf("expected 1 SCHEDULED/QUEUED run for ONCE job, got %d", n)
	}
	if n := countDispatchOutbox(t, ctx, db, onceID); n != 1 {
		t.Fatalf("expected 1 JOB_DISPATCH outbox row for ONCE job, got %d", n)
	}

	cronNext := queryJobNextRun(t, ctx, db, cronID)
	if !cronNext.Valid || !cronNext.Time.After(now) {
		t.Fatalf("expected CRON job next_run_at after %v, got %v", now, cronNext)
	}
	if n := countJobRuns(t, ctx, db, cronID); n != 1 {
		t.Fatalf("expected 1 SCHEDULED/QUEUED run for CRON job, got %d", n)
	}
	if n := countDispatchOutbox(t, ctx, db, cronID); n != 1 {
		t.Fatalf("expected 1 JOB_DISPATCH outbox row for CRON job, got %d", n)
	}

	// Processing again at the same timestamp must not create new runs.
	count, err = svc.ProcessDueJobs(ctx, 10, now)
	if err != nil {
		t.Fatalf("second ProcessDueJobs returned error: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 processed jobs on second run, got %d", count)
	}
	if n := countTotalJobRuns(t, ctx, db, onceID); n != 1 {
		t.Fatalf("expected total 1 run for ONCE job after re-run, got %d", n)
	}
	if n := countTotalJobRuns(t, ctx, db, cronID); n != 1 {
		t.Fatalf("expected total 1 run for CRON job after re-run, got %d", n)
	}
}

func TestProcessDueJobsSavepointIsolatesBadCron(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "scheduler", nil)
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 19, 0, 0, 0, time.UTC)
	past := now.Add(-10 * time.Minute)

	badCronID := insertCronJob(t, ctx, db, "cron-invalid", "not a cron", past)
	onceID := insertOnceJob(t, ctx, db, "once-valid", past)

	svc := scheduler.NewService(db)
	count, err := svc.ProcessDueJobs(ctx, 10, now)
	if err == nil {
		t.Fatal("expected error for invalid cron expression, got nil")
	}
	if count != 1 {
		t.Fatalf("expected 1 processed job, got %d", count)
	}

	if next := queryJobNextRun(t, ctx, db, onceID); next.Valid {
		t.Fatalf("expected valid ONCE job next_run_at to be NULL, got %v", next.Time)
	}
	if n := countJobRuns(t, ctx, db, onceID); n != 1 {
		t.Fatalf("expected 1 run for valid ONCE job, got %d", n)
	}
	if n := countDispatchOutbox(t, ctx, db, onceID); n != 1 {
		t.Fatalf("expected 1 outbox row for valid ONCE job, got %d", n)
	}

	if n := countTotalJobRuns(t, ctx, db, badCronID); n != 0 {
		t.Fatalf("expected 0 runs for invalid CRON job, got %d", n)
	}
	if next := queryJobNextRun(t, ctx, db, badCronID); !next.Valid || !next.Time.Equal(past) {
		t.Fatalf("expected invalid CRON job next_run_at to remain %v, got %v", past, next)
	}
}
