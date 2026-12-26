package database

import (
	"context"
	"database/sql"
	"errors"

	"github.com/fishstick/internal/database/sqlc"
	"github.com/google/uuid"
)

const defaultDispatchLockSeconds = 30

// Dispatch is a claimed JOB_DISPATCH row from the outbox_events queue.
type Dispatch struct {
	ID      uuid.UUID
	RunID   uuid.UUID
	Message []byte
}

// ReadDispatch claims the next due JOB_DISPATCH row in outbox_events using
// FOR UPDATE SKIP LOCKED and marks it INFLIGHT with a visibility timeout owned
// by workerID. It returns sql.ErrNoRows when no dispatch is currently available.
func ReadDispatch(ctx context.Context, tx *sql.Tx, workerID string) (Dispatch, error) {
	if tx == nil {
		return Dispatch{}, errors.New("dispatch transaction is required")
	}
	if workerID == "" {
		return Dispatch{}, errors.New("dispatch worker ID is required")
	}
	row, err := sqlc.New(tx).ClaimNextDispatch(ctx, sqlc.ClaimNextDispatchParams{
		LockedBy:    sql.NullString{String: workerID, Valid: true},
		LockSeconds: defaultDispatchLockSeconds,
	})
	if err != nil {
		return Dispatch{}, err
	}
	return Dispatch{
		ID:      row.ID,
		RunID:   row.RunID,
		Message: row.Message,
	}, nil
}

// DeleteDispatch deletes a claimed dispatch row from outbox_events.
func DeleteDispatch(ctx context.Context, tx *sql.Tx, messageID uuid.UUID) error {
	if tx == nil {
		return errors.New("dispatch transaction is required")
	}
	return sqlc.New(tx).DeleteOutboxEvent(ctx, messageID)
}
