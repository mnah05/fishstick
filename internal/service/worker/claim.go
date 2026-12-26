package worker

import (
	"context"
	"database/sql"
	"time"

	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/model/execution"
	"github.com/google/uuid"
)

func (s *Service) claimRun(ctx context.Context, runID uuid.UUID) (execution.Run, error) {
	ctx, cancel := database.TxContext(ctx, s.settings.TxTimeout)
	defer cancel()
	// Lock the job before the run, matching API job-update serialization.
	// The SQL claim increments fencing_token so a reclaimed lease rejects old workers.
	tx, q, err := database.BeginQueries(ctx, s.db, nil)
	if err != nil {
		return execution.Run{}, err
	}
	defer tx.Rollback()
	run, err := database.LockJobRunForUpdate(ctx, q, runID)
	if err != nil {
		return execution.Run{}, err
	}
	claimed, err := q.ClaimRunToRunning(ctx, sqlc.ClaimRunToRunningParams{
		ID:             run.ID,
		JobID:          run.JobID,
		WorkerID:       owner(s.settings.WorkerID),
		LeaseExpiresAt: sql.NullTime{Time: time.Now().Add(s.settings.Lease).UTC(), Valid: true},
	})
	if err != nil {
		return execution.Run{}, err
	}
	if err = tx.Commit(); err != nil {
		return execution.Run{}, err
	}
	return execution.Run(claimed), nil
}

func (s *Service) failExpiredRun(ctx context.Context, runID uuid.UUID) error {
	ctx, cancel := database.TxContext(ctx, s.settings.TxTimeout)
	defer cancel()
	// A crashed worker on its final try has no handler left to report failure.
	// The lease guard and DLQ insert run in one transaction when its message returns.
	tx, q, err := database.BeginQueries(ctx, s.db, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	n, err := q.FailExpiredRun(ctx, runID)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	if err = q.InsertDeadLetter(ctx, runID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Service) completeExpiredCancellation(ctx context.Context, runID uuid.UUID) error {
	ctx, cancel := database.TxContext(ctx, s.settings.TxTimeout)
	defer cancel()
	tx, q, err := database.BeginQueries(ctx, s.db, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	n, err := q.CompleteExpiredRunCancelled(ctx, runID)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	return tx.Commit()
}
