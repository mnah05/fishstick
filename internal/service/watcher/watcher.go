// Package watcher recovers expired leases in independent transactions.
package watcher

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/messaging"
	"github.com/fishstick/internal/runstatus"
	"github.com/google/uuid"
)

type Service struct {
	db        *sql.DB
	q         *sqlc.Queries
	txTimeout time.Duration
}

func NewService(db *sql.DB, txTimeout time.Duration) *Service {
	return &Service{db: db, q: sqlc.New(db), txTimeout: txTimeout}
}

func insertRetryDispatch(ctx context.Context, q *sqlc.Queries, runID uuid.UUID) error {
	outboxID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	message, err := messaging.EncodeDispatch(runID)
	if err != nil {
		return err
	}
	return q.InsertRetryDispatch(ctx, sqlc.InsertRetryDispatchParams{
		ID:      outboxID,
		Message: message,
		RunID:   runID,
	})
}

func (s *Service) recoverExpiredRun(ctx context.Context, runID uuid.UUID) (bool, error) {
	// Recover one expired run atomically so its status and retry dispatch cannot diverge.
	tx, q, err := database.BeginQueries(ctx, s.db, nil)
	if err != nil {
		return false, fmt.Errorf("begin recovery transaction: %w", err)
	}
	defer tx.Rollback()

	// Lock the job and run in the same order as worker claims and API updates.
	run, err := database.LockJobRunForUpdate(ctx, q, runID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("lock job and run: %w", err)
	}
	// A worker may have renewed its lease after the candidate scan. Each
	// conditional update checks expiry again while the run is locked.
	var changed int64
	switch {
	case run.Status == runstatus.CancelRequested:
		changed, err = q.CompleteExpiredRunCancelled(ctx, runID)
	case run.Status != runstatus.Running:
		return false, nil
	case run.AttemptCount >= run.MaxAttempts:
		changed, err = q.FailExpiredRun(ctx, runID)
		if err == nil && changed != 0 {
			err = q.InsertDeadLetter(ctx, runID)
		}
	default:
		// Enqueue the delayed dispatch atomically with the RETRY_WAIT transition.
		changed, err = q.RetryExpiredRun(ctx, runID)
		if err == nil && changed != 0 {
			err = insertRetryDispatch(ctx, q, runID)
		}
	}
	if err != nil {
		return false, fmt.Errorf("recover expired %s run: %w", run.Status, err)
	}
	if changed == 0 {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit recovery: %w", err)
	}
	return true, nil
}

func (s *Service) ProcessBatch(ctx context.Context, batchSize int) (int, error) {
	// Include expired cancellation requests because claimed messages are gone.
	listCtx, cancelList := database.TxContext(ctx, s.txTimeout)
	ids, err := s.q.ListExpiredRunIDs(listCtx, int32(batchSize))
	cancelList()
	if err != nil {
		return 0, fmt.Errorf("list expired runs: %w", err)
	}
	recovered := 0
	var failures error
	for _, id := range ids {
		// Recover each run independently so one failure does not block the rest.
		// Each recovery transaction gets its own deadline so one slow row cannot
		// hold locks for the whole batch.
		runCtx, cancel := database.TxContext(ctx, s.txTimeout)
		ok, err := s.recoverExpiredRun(runCtx, id)
		cancel()
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("recover run %s: %w", id, err))
			continue
		}
		if ok {
			recovered++
		}
	}
	return recovered, failures
}
