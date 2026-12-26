package worker

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/messaging"
	"github.com/fishstick/internal/model/execution"
	"github.com/fishstick/internal/runstatus"
	"github.com/google/uuid"
)

func (s *Service) finishRun(ctx context.Context, run execution.Run, result []byte, handlerErr error) error {
	ctx, cancel := database.TxContext(ctx, s.settings.TxTimeout)
	defer cancel()
	tx, q, err := database.BeginQueries(ctx, s.db, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := database.LockJobRunForUpdate(ctx, q, run.ID)
	if err != nil {
		return err
	}

	// A cancellation can arrive between the last heartbeat and handler return.
	// All completion writes must use the token from the original claim, even
	// after locking and rereading a newer version of the run.
	switch {
	case current.Status == runstatus.CancelRequested:
		err = s.completeCancellation(ctx, q, run, "cancel")
	case handlerErr == nil:
		var n int64
		n, err = q.CompleteRunSucceeded(ctx, sqlc.CompleteRunSucceededParams{
			ID:           run.ID,
			WorkerID:     owner(s.settings.WorkerID),
			FencingToken: run.FencingToken,
			Result:       sql.Null[[]byte]{V: result, Valid: len(result) > 0},
		})
		if err == nil && n == 0 {
			err = s.completeCancellation(ctx, q, run, "success")
		}
	default:
		err = s.finishFailure(ctx, q, run, handlerErr.Error())
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Service) completeCancellation(ctx context.Context, q *sqlc.Queries, run execution.Run, attempt string) error {
	n, err := q.CompleteRunCancelled(ctx, sqlc.CompleteRunCancelledParams{
		ID:           run.ID,
		WorkerID:     owner(s.settings.WorkerID),
		FencingToken: run.FencingToken,
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%s completion rejected by fencing guard", attempt)
	}
	return nil
}

func (s *Service) finishFailure(ctx context.Context, q *sqlc.Queries, run execution.Run, message string) error {
	n, err := q.ScheduleRunRetry(ctx, sqlc.ScheduleRunRetryParams{
		ID:           run.ID,
		WorkerID:     owner(s.settings.WorkerID),
		FencingToken: run.FencingToken,
		LastError:    sql.NullString{String: message, Valid: true},
	})
	if err != nil {
		return err
	}
	if n == 0 {
		n, err = q.FailRunPermanent(ctx, sqlc.FailRunPermanentParams{
			ID:           run.ID,
			WorkerID:     owner(s.settings.WorkerID),
			FencingToken: run.FencingToken,
			LastError:    sql.NullString{String: message, Valid: true},
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return s.completeCancellation(ctx, q, run, "failure")
		}
		return q.InsertDeadLetter(ctx, run.ID)
	}
	// Enqueue the delayed dispatch atomically with the RETRY_WAIT transition.
	return insertRetryDispatch(ctx, q, run.ID)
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
