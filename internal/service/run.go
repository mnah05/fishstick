package service

import (
	"context"
	"strings"
	"time"

	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/model/page"
	"github.com/fishstick/internal/model/run"
	"github.com/google/uuid"
)

func (s *Service) GetJobRun(ctx context.Context, jobID, runID uuid.UUID) (run.RunResponse, error) {
	row, err := s.q.GetJobRun(ctx, sqlc.GetJobRunParams{ID: runID, JobID: jobID})
	if err != nil {
		return run.RunResponse{}, lookup("run", err)
	}
	return runToResponse(row), nil
}

func (s *Service) ListJobRuns(ctx context.Context, jobID uuid.UUID, p page.Page) (run.ListJobRunsResponse, error) {
	rows, err := s.q.ListJobRunsPage(ctx, sqlc.ListJobRunsPageParams{
		JobID:  jobID,
		Limit:  p.Limit + 1,
		Cursor: optionalID(p.Cursor),
	})
	if err != nil {
		return run.ListJobRunsResponse{}, internal("failed to list runs", err)
	}
	return runPage(rows, p.Limit), nil
}

func (s *Service) ListRuns(ctx context.Context, q run.ListRunsQuery) (run.ListJobRunsResponse, error) {
	rows, err := s.q.ListRunsPage(ctx, sqlc.ListRunsPageParams{
		JobID:         optionalID(q.JobID),
		Limit:         q.Limit + 1,
		Cursor:        optionalID(q.Cursor),
		EventType:     optionalString(q.EventType),
		Status:        optionalString(q.Status),
		TriggerSource: optionalString(q.TriggerSource),
	})
	if err != nil {
		return run.ListJobRunsResponse{}, internal("failed to list runs", err)
	}
	return runPage(rows, q.Limit), nil
}

type CancelRunResult struct {
	Run         run.RunResponse
	Cooperative bool
}

func (s *Service) CancelRun(ctx context.Context, id uuid.UUID, p run.CancelRunPayload) (CancelRunResult, error) {
	var reason string
	if p.Reason != nil {
		reason = strings.TrimSpace(*p.Reason)
	}
	now := time.Now().UTC()
	tx, q, err := s.begin(ctx)
	if err != nil {
		return CancelRunResult{}, internal("failed to begin transaction", err)
	}
	defer tx.Rollback()
	row, err := q.GetJobRunByIDForUpdate(ctx, id)
	if err != nil {
		return CancelRunResult{}, lookup("run", err)
	}
	current := runToResponse(row)
	disposition := cancelDispositionFor(current.Status)
	commitMessage := "failed to commit"
	switch disposition {
	case cancelAlreadyRequested:
	case cancelTerminal:
		return CancelRunResult{}, &Failure{Code: "RUN_ALREADY_TERMINAL", Message: "run is already in a terminal state", Details: map[string]string{"status": current.Status}}
	case cancelCooperatively, cancelImmediately:
		writeMessage := "failed to cancel run"
		commitMessage = writeMessage
		if disposition == cancelCooperatively {
			writeMessage = "failed to request cancellation"
			commitMessage = "failed to commit cancellation request"
		}
		row, err = q.CancelRun(ctx, sqlc.CancelRunParams{
			ID:                id,
			CancelRequestedAt: nullTime(&now),
			CancelReason:      optionalString(reason),
		})
		if err != nil {
			return CancelRunResult{}, internal(writeMessage, err)
		}
		current = runToResponse(row)
	default:
		return CancelRunResult{}, &Failure{Code: "RUN_NOT_CANCELLABLE", Message: "run cannot be cancelled in its current state", Details: map[string]string{"status": current.Status}}
	}
	if err := tx.Commit(); err != nil {
		return CancelRunResult{}, internal(commitMessage, err)
	}
	return CancelRunResult{Run: current, Cooperative: disposition == cancelCooperatively}, nil
}

func runPage(rows []sqlc.JobRun, limit int32) run.ListJobRunsResponse {
	rows, next := paginate(rows, limit, func(row sqlc.JobRun) string { return row.ID.String() })
	data := make([]run.RunResponse, 0, len(rows))
	for _, row := range rows {
		data = append(data, runToResponse(row))
	}
	return run.ListJobRunsResponse{Data: data, NextCursor: next}
}

func runToResponse(row sqlc.JobRun) run.RunResponse {
	return run.RunResponse{
		ID: row.ID.String(), JobID: row.JobID.String(), RetryOfRunID: nullUUIDPtr(row.RetryOfRunID),
		TriggerSource: row.TriggerSource, ScheduledFor: row.ScheduledFor,
		EventType: row.EventTypeSnapshot, Payload: row.PayloadSnapshot,
		TimeoutSeconds: row.TimeoutSeconds, Status: row.Status, AttemptCount: row.AttemptCount,
		MaxAttempts: row.MaxAttempts, WorkerID: nullStringPtr(row.WorkerID),
		LeaseExpiresAt: nullTimePtr(row.LeaseExpiresAt), HeartbeatAt: nullTimePtr(row.HeartbeatAt),
		RetryAt: nullTimePtr(row.RetryAt), DeadlineAt: nullTimePtr(row.DeadlineAt),
		StartedAt: nullTimePtr(row.StartedAt), LastAttemptStartedAt: nullTimePtr(row.LastAttemptStartedAt),
		FinishedAt: nullTimePtr(row.FinishedAt), CancelRequestedAt: nullTimePtr(row.CancelRequestedAt),
		CancelledAt: nullTimePtr(row.CancelledAt), CancelReason: nullStringPtr(row.CancelReason),
		LastError: nullStringPtr(row.LastError), ExitCode: nullInt32Ptr(row.ExitCode), Result: nullRawMessage(row.Result),
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
}
