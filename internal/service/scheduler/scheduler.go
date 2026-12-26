// Package scheduler creates scheduled occurrences and advances job schedules.
package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/messaging"
	"github.com/fishstick/internal/schedule"
	"github.com/google/uuid"
)

type Service struct{ db *sql.DB }

func NewService(db *sql.DB) *Service { return &Service{db: db} }

func (s *Service) ProcessDueJobs(ctx context.Context, batchSize int, now time.Time) (int, error) {
	// Begin one transaction for this batch. Its row locks stay held until
	// the batch commits. Each job uses a savepoint so one bad schedule rolls
	// back only that occurrence and leaves it due.
	tx, q, err := database.BeginQueries(ctx, s.db, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin scheduler transaction: %w", err)
	}
	defer tx.Rollback()
	// FOR UPDATE SKIP LOCKED lets competing schedulers take different rows.
	jobs, err := q.ListDueScheduledJobs(ctx, sqlc.ListDueScheduledJobsParams{
		Now:       sql.NullTime{Time: now, Valid: true},
		BatchSize: int32(batchSize),
	})
	if err != nil {
		return 0, fmt.Errorf("select due jobs: %w", err)
	}

	var failed error
	done := 0
	for _, job := range jobs {
		if !job.NextRunAt.Valid {
			failed = errors.Join(failed, fmt.Errorf("due job %s has no next_run_at", job.ID))
			continue
		}
		if err := q.BeginSchedulerOccurrence(ctx); err != nil {
			return 0, fmt.Errorf("begin job savepoint: %w", err)
		}
		if err := createOccurrence(ctx, q, job, now); err != nil {
			if rollbackErr := q.RollbackSchedulerOccurrence(ctx); rollbackErr != nil {
				return done, fmt.Errorf("roll back job %s: %w", job.ID, rollbackErr)
			}
			if releaseErr := q.ReleaseSchedulerOccurrence(ctx); releaseErr != nil {
				return done, fmt.Errorf("release failed job savepoint: %w", releaseErr)
			}
			failed = errors.Join(failed, fmt.Errorf("process job %s: %w", job.ID, err))
			continue
		}
		if err := q.ReleaseSchedulerOccurrence(ctx); err != nil {
			return done, fmt.Errorf("release job savepoint: %w", err)
		}
		done++
	}
	// Commit the occurrences that succeeded. Failed jobs stay due.
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit scheduler transaction: %w", err)
	}
	return done, failed
}

func createOccurrence(ctx context.Context, q *sqlc.Queries, job sqlc.ListDueScheduledJobsRow, now time.Time) error {
	// Calculate the schedule after this occurrence: clear ONCE jobs, while
	// cron jobs move directly to their next future tick after downtime.
	var nextRun sql.NullTime
	switch job.ScheduleType {
	case "ONCE":
		// The occurrence consumes this one-time schedule. Migration 00003 allows
		// NULL here to represent that it has been exhausted.
		nextRun = sql.NullTime{}
	case "CRON":
		if !job.CronExpression.Valid {
			return fmt.Errorf("cron job has no expression")
		}
		// Compute from now so ticks missed during downtime are skipped. The
		// shared calculator uses the job's IANA timezone, including DST.
		next, err := schedule.NextCron(job.CronExpression.String, job.Timezone, now)
		if err != nil {
			return err
		}
		nextRun = sql.NullTime{Time: next, Valid: true}
	default:
		return fmt.Errorf("unsupported due schedule type %q", job.ScheduleType)
	}

	// Create (or reuse by unique occurrence key) the queued scheduled run.
	runID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generate run ID: %w", err)
	}
	// Insert the run and its JOB_DISPATCH outbox row in the same savepoint.
	// A conflict on the occurrence key reuses the persisted run ID.
	if err := q.CreateScheduledRun(ctx, sqlc.CreateScheduledRunParams{
		ID:                runID,
		JobID:             job.ID,
		ScheduledFor:      job.NextRunAt.Time,
		EventTypeSnapshot: job.EventType,
		PayloadSnapshot:   job.Payload,
		TimeoutSeconds:    job.TimeoutSeconds,
		RetryDelaySeconds: job.RetryDelaySeconds,
		MaxAttempts:       job.MaxAttempts,
		CreatedAt:         now,
	}); err != nil {
		return fmt.Errorf("insert scheduled run: %w", err)
	}
	actualRunID, err := q.GetScheduledRunID(ctx, sqlc.GetScheduledRunIDParams{
		JobID:        job.ID,
		ScheduledFor: job.NextRunAt.Time,
	})
	if err != nil {
		return fmt.Errorf("load scheduled run ID: %w", err)
	}
	outboxID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("insert scheduled dispatch outbox: %w", err)
	}
	message, err := messaging.EncodeDispatch(actualRunID)
	if err != nil {
		return fmt.Errorf("insert scheduled dispatch outbox: %w", err)
	}
	if err := q.CreateScheduledDispatchOutbox(ctx, sqlc.CreateScheduledDispatchOutboxParams{
		ID:        outboxID,
		RunID:     actualRunID,
		Message:   message,
		CreatedAt: now,
	}); err != nil {
		return fmt.Errorf("insert scheduled dispatch outbox: %w", err)
	}
	if err := q.AdvanceJobSchedule(ctx, sqlc.AdvanceJobScheduleParams{
		ID:        job.ID,
		NextRunAt: nextRun,
	}); err != nil {
		return fmt.Errorf("advance job schedule: %w", err)
	}
	return nil
}
