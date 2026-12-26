package service

import (
	"context"

	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/model/dlq"
	"github.com/google/uuid"
)

func (s *Service) GetDeadLetter(ctx context.Context, runID uuid.UUID) (dlq.DeadLetterResponse, error) {
	row, err := s.q.GetDeadLetter(ctx, runID)
	if err != nil {
		return dlq.DeadLetterResponse{}, lookup("dead-letter entry", err)
	}
	return deadLetterToResponse(row), nil
}

func (s *Service) ListDeadLetters(ctx context.Context, q dlq.ListDeadLettersQuery) (dlq.DeadLetterListResponse, error) {
	rows, err := s.q.ListDeadLetterPage(ctx, sqlc.ListDeadLetterPageParams{
		Limit:            q.Limit + 1,
		JobID:            optionalID(q.JobID),
		RunID:            optionalID(q.RunID),
		ResolutionStatus: optionalString(q.ResolutionStatus),
		Cursor:           nullTime(q.Cursor),
		CursorRunID:      optionalID(q.CursorRunID),
	})
	if err != nil {
		return dlq.DeadLetterListResponse{}, internal("failed to list dead-letter entries", err)
	}
	rows, next := paginate(rows, q.Limit, func(row sqlc.DeadLetterJob) string { return dlq.EncodeCursor(deadLetterToResponse(row)) })
	data := make([]dlq.DeadLetterResponse, 0, len(rows))
	for _, row := range rows {
		data = append(data, deadLetterToResponse(row))
	}
	return dlq.DeadLetterListResponse{Data: data, NextCursor: next}, nil
}

func deadLetterToResponse(row sqlc.DeadLetterJob) dlq.DeadLetterResponse {
	r := dlq.DeadLetterResponse{
		RunID:            row.RunID.String(),
		JobID:            row.JobID.String(),
		FailureReason:    row.FailureReason,
		AttemptCount:     row.AttemptCount,
		FailedAt:         row.FailedAt,
		ResolutionStatus: row.ResolutionStatus,
	}
	if row.LastError.Valid {
		v := row.LastError.String
		r.LastError = &v
	}
	if row.ResolvedAt.Valid {
		v := row.ResolvedAt.Time
		r.ResolvedAt = &v
	}
	if row.RetryRunID.Valid {
		v := row.RetryRunID.UUID.String()
		r.RetryRunID = &v
	}
	return r
}
