package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/messaging"
	"github.com/fishstick/internal/model/job"
	"github.com/fishstick/internal/model/run"
	"github.com/fishstick/internal/model/validation"
	"github.com/google/uuid"
)

const (
	defaultMaxAttempts       int32 = 3
	defaultRetryDelaySeconds int32 = 30
	defaultTimeoutSeconds    int32 = 120
)

type CreateJobResult struct {
	Job      job.JobResponse
	Replayed bool
}

func requestHashSHA256(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", internal("failed to hash request", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func keyConflict() error {
	return &Failure{Code: "IDEMPOTENCY_KEY_REUSED", Message: "idempotency key was already used with a different request body"}
}

func (s *Service) replay(ctx context.Context, key, hash string) (CreateJobResult, error) {
	row, err := s.q.GetJobByCreateIdempotencyKey(ctx, optionalString(key))
	if errors.Is(err, sql.ErrNoRows) {
		return CreateJobResult{}, nil
	}
	if err != nil {
		return CreateJobResult{}, internal("failed to lookup idempotency key", err)
	}
	if row.CreateRequestHash.Valid && row.CreateRequestHash.String != hash {
		return CreateJobResult{}, keyConflict()
	}
	return CreateJobResult{Job: jobToResponse(row), Replayed: true}, nil
}

func (s *Service) CreateJob(ctx context.Context, p job.CreateJobPayload, key string) (CreateJobResult, error) {
	p.Name = strings.TrimSpace(p.Name)
	p.EventType = strings.TrimSpace(p.EventType)
	next, err := job.ScheduleFromCreate(p).NextRun(time.Now().UTC())
	if err != nil {
		return CreateJobResult{}, invalid(err.Error())
	}
	payload, err := job.NormalizePayload(p.Payload)
	if err != nil {
		return CreateJobResult{}, invalid(err.Error())
	}
	var hash string
	if key != "" {
		if err := validation.Text(key); err != nil {
			return CreateJobResult{}, invalid(err.Error())
		}
		// Hash the original request before applying defaults. Resolve historic
		// keys before enforcing the byte limits for new index entries.
		hash, err = requestHashSHA256(p)
		if err != nil {
			return CreateJobResult{}, err
		}
		replay, err := s.replay(ctx, key, hash)
		if err != nil || replay.Replayed {
			return replay, err
		}
		if len(key) > job.MaxIndexedBytes {
			return CreateJobResult{}, invalid("Idempotency-Key must not exceed 2048 bytes")
		}
	}
	if len(p.EventType) > job.MaxIndexedBytes {
		return CreateJobResult{}, invalid("event_type must not exceed 2048 bytes")
	}
	id, err := uuid.NewV7()
	if err != nil {
		return CreateJobResult{}, internal("failed to prepare job", err)
	}
	row, err := s.q.CreateJob(ctx, buildCreateJobParams(id, p, payload, next, key, hash))
	if err != nil {
		if key != "" && isUniqueViolation(err) {
			replay, replayErr := s.replay(ctx, key, hash)
			if replayErr != nil || replay.Replayed {
				return replay, replayErr
			}
		}
		return CreateJobResult{}, internal("failed to create job", err)
	}
	return CreateJobResult{Job: jobToResponse(row)}, nil
}

func (s *Service) UpdateJob(ctx context.Context, id uuid.UUID, p job.UpdateJobPayload) (job.JobResponse, error) {
	tx, q, err := s.begin(ctx)
	if err != nil {
		return job.JobResponse{}, internal("failed to begin transaction", err)
	}
	defer tx.Rollback()
	row, err := q.GetJobForUpdate(ctx, id)
	if err != nil {
		return job.JobResponse{}, lookup("job", err)
	}
	existing := jobToResponse(row)
	busy, err := q.JobHasBusyRun(ctx, id)
	if err != nil {
		return job.JobResponse{}, internal("failed to check active runs", err)
	}
	if busy {
		return job.JobResponse{}, &Failure{Code: "JOB_BUSY", Message: "job has a running execution"}
	}
	merged, err := job.MergeJobUpdate(existing, p)
	if err != nil {
		return job.JobResponse{}, invalid(err.Error())
	}
	// An exhausted ONCE has no next occurrence. A metadata edit must not
	// revalidate its historical scheduled_at or schedule another occurrence.
	exhausted := existing.ScheduleType == job.ScheduleOnce && existing.NextRunAt == nil
	if !exhausted || p.ChangesSchedule() {
		merged.NextRunAt, err = job.ScheduleFromJob(merged).NextRun(time.Now().UTC())
		if err != nil {
			return job.JobResponse{}, invalid(err.Error())
		}
	}
	if err := q.UpdateJob(ctx, jobToUpdateParams(id, merged)); err != nil {
		return job.JobResponse{}, internal("failed to update job", err)
	}
	updatedRow, err := q.GetJob(ctx, id)
	if err != nil {
		return job.JobResponse{}, internal("failed to load updated job", err)
	}
	if err := tx.Commit(); err != nil {
		return job.JobResponse{}, internal("failed to commit updated job", err)
	}
	return jobToResponse(updatedRow), nil
}

func (s *Service) ListJobs(ctx context.Context, q job.ListJobsQuery) (job.ListJobsResponse, error) {
	rows, err := s.q.ListJobsPage(ctx, sqlc.ListJobsPageParams{
		Limit:        q.Limit + 1,
		Cursor:       optionalID(q.Cursor),
		ScheduleType: optionalString(q.ScheduleType),
		EventType:    optionalString(q.EventType),
	})
	if err != nil {
		return job.ListJobsResponse{}, internal("failed to list jobs", err)
	}
	rows, next := paginate(rows, q.Limit, func(row sqlc.ListJobsPageRow) string { return row.ID.String() })
	data := make([]job.ListJobItem, 0, len(rows))
	for _, row := range rows {
		data = append(data, listJobItemFromRow(row))
	}
	return job.ListJobsResponse{Data: data, NextCursor: next}, nil
}

func (s *Service) GetJob(ctx context.Context, id uuid.UUID) (job.GetJobResponse, error) {
	var out job.GetJobResponse
	row, err := s.q.GetJob(ctx, id)
	if err != nil {
		return out, lookup("job", err)
	}
	out.JobResponse = jobToResponse(row)
	latestRow, err := s.q.GetLatestJobRunSummary(ctx, id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return out, internal("failed to load latest run", err)
	}
	if err == nil {
		summary := latestRunSummary(latestRow)
		out.LatestRun = &summary
	}
	countRows, err := s.q.JobRunStatusCounts(ctx, id)
	if err != nil {
		return out, internal("failed to load run counts", err)
	}
	counts := make(map[string]int64, len(countRows))
	for _, r := range countRows {
		counts[r.Status] = r.Count
	}
	out.RunCounts = counts
	return out, nil
}

func (s *Service) TriggerJob(ctx context.Context, jobID uuid.UUID, key string) (run.RunResponse, error) {
	if err := validation.Text(key); err != nil {
		return run.RunResponse{}, invalid(err.Error())
	}
	hash, err := requestHashSHA256(struct{}{})
	if err != nil {
		return run.RunResponse{}, err
	}
	tx, q, err := s.begin(ctx)
	if err != nil {
		return run.RunResponse{}, internal("failed to begin transaction", err)
	}
	defer tx.Rollback()
	if len(key) <= job.MaxIndexedBytes {
		runID, err := uuid.NewV7()
		if err != nil {
			return run.RunResponse{}, internal("failed to generate run ID", err)
		}
		// ManualJobRunWithOutbox inserts the run and outbox dispatch atomically; conflicts return no rows.
		created, err := createManualRun(ctx, q, jobID, runID, key, hash)
		if err == nil {
			if err := tx.Commit(); err != nil {
				return run.RunResponse{}, internal("failed to commit triggered run", err)
			}
			return created, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return run.RunResponse{}, internal("failed to create job run and dispatch event", err)
		}
	}
	// A no-row insert can mean either a replay or a missing parent. A
	// historical oversized key may still be replayed, but never inserted.
	row, err := q.GetManualRunByIdempotencyKey(ctx, sqlc.GetManualRunByIdempotencyKeyParams{
		JobID:                 jobID,
		TriggerIdempotencyKey: optionalString(key),
	})
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return run.RunResponse{}, internal("failed to lookup idempotency key", err)
	}
	if rollbackErr := tx.Rollback(); rollbackErr != nil {
		return run.RunResponse{}, internal("failed to finish transaction", rollbackErr)
	}
	if err != nil {
		if len(key) > job.MaxIndexedBytes {
			return run.RunResponse{}, invalid("Idempotency-Key must not exceed 2048 bytes")
		}
		return run.RunResponse{}, lookup("job", err)
	}
	if !row.TriggerRequestHash.Valid || row.TriggerRequestHash.String != hash {
		return run.RunResponse{}, keyConflict()
	}
	return runToResponse(row), nil
}

func createManualRun(ctx context.Context, q *sqlc.Queries, jobID, runID uuid.UUID, key, hash string) (run.RunResponse, error) {
	outboxID, err := uuid.NewV7()
	if err != nil {
		return run.RunResponse{}, err
	}
	message, err := messaging.EncodeDispatch(runID)
	if err != nil {
		return run.RunResponse{}, err
	}
	row, err := q.ManualJobRunWithOutbox(ctx, sqlc.ManualJobRunWithOutboxParams{
		JobID:                 jobID,
		ID:                    runID,
		TriggerIdempotencyKey: optionalString(key),
		TriggerRequestHash:    optionalString(hash),
		OutboxID:              outboxID,
		Message:               message,
	})
	if err != nil {
		return run.RunResponse{}, err
	}
	return run.RunResponse{
		ID: row.ID.String(), JobID: row.JobID.String(),
		TriggerSource: row.TriggerSource, ScheduledFor: row.ScheduledFor,
		EventType: row.EventTypeSnapshot, Payload: row.PayloadSnapshot,
		TimeoutSeconds: row.TimeoutSeconds, Status: row.Status, AttemptCount: row.AttemptCount,
		MaxAttempts: row.MaxAttempts, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}, nil
}

func buildCreateJobParams(id uuid.UUID, req job.CreateJobPayload, payload json.RawMessage, nextRun *time.Time, key, hash string) sqlc.CreateJobParams {
	return sqlc.CreateJobParams{
		ID:                   id,
		Name:                 req.Name,
		EventType:            req.EventType,
		Payload:              payload,
		ScheduleType:         req.ScheduleType,
		ScheduledAt:          nullTime(req.ScheduledAt),
		CronExpression:       nullString(req.CronExpression),
		Timezone:             job.TimezoneOrDefault(req.Timezone),
		NextRunAt:            nullTime(nextRun),
		MaxAttempts:          int32OrDefault(req.MaxAttempts, defaultMaxAttempts),
		RetryDelaySeconds:    int32OrDefault(req.RetryDelaySeconds, defaultRetryDelaySeconds),
		TimeoutSeconds:       int32OrDefault(req.TimeoutSeconds, defaultTimeoutSeconds),
		CreateIdempotencyKey: optionalString(key),
		CreateRequestHash:    optionalString(hash),
	}
}

// int32OrDefault applies server defaults for retry/timeout fields when the client omits them.
func int32OrDefault(value *int32, defaultValue int32) int32 {
	if value == nil {
		return defaultValue
	}
	return *value
}

// jobToUpdateParams copies the merged in-memory job into sqlc's UpdateJob argument struct.
// updated_at is owned by the jobs_set_updated_at trigger.
func jobToUpdateParams(id uuid.UUID, j job.JobResponse) sqlc.UpdateJobParams {
	return sqlc.UpdateJobParams{
		ID:                id,
		Name:              j.Name,
		EventType:         j.EventType,
		Payload:           j.Payload,
		ScheduleType:      j.ScheduleType,
		ScheduledAt:       nullTime(j.ScheduledAt),
		CronExpression:    nullString(j.CronExpression),
		Timezone:          j.Timezone,
		NextRunAt:         nullTime(j.NextRunAt),
		MaxAttempts:       j.MaxAttempts,
		RetryDelaySeconds: j.RetryDelaySeconds,
		TimeoutSeconds:    j.TimeoutSeconds,
	}
}

// jobToResponse maps a sqlc job row to API JSON (UUID as string, NULL columns as JSON null).
func jobToResponse(row sqlc.Job) job.JobResponse {
	return job.JobResponse{
		ID:                row.ID.String(),
		Name:              row.Name,
		EventType:         row.EventType,
		Payload:           row.Payload,
		ScheduleType:      row.ScheduleType,
		ScheduledAt:       nullTimePtr(row.ScheduledAt),
		CronExpression:    nullStringPtr(row.CronExpression),
		Timezone:          row.Timezone,
		NextRunAt:         nullTimePtr(row.NextRunAt),
		MaxAttempts:       row.MaxAttempts,
		RetryDelaySeconds: row.RetryDelaySeconds,
		TimeoutSeconds:    row.TimeoutSeconds,
		CreatedAt:         row.CreatedAt,
		UpdatedAt:         row.UpdatedAt,
	}
}

// latestRunSummary maps the get-job latest-run query row into GetJobResponse.LatestRun.
func latestRunSummary(row sqlc.GetLatestJobRunSummaryRow) job.LatestRunSummary {
	return job.LatestRunSummary{
		ID:           row.ID.String(),
		Status:       row.Status,
		AttemptCount: row.AttemptCount,
		ScheduledFor: row.ScheduledFor,
		StartedAt:    nullTimePtr(row.StartedAt),
		FinishedAt:   nullTimePtr(row.FinishedAt),
		LastError:    nullStringPtr(row.LastError),
	}
}

// listJobItemFromRow builds one list entry, attaching a brief latest run when the list query joined one.
func listJobItemFromRow(row sqlc.ListJobsPageRow) job.ListJobItem {
	item := job.ListJobItem{JobResponse: jobToResponse(listRowJob(row))}
	if row.LatestRunID.Valid {
		item.LatestRun = &job.LatestRunBrief{ID: row.LatestRunID.UUID.String(), Status: row.LatestRunStatus.String}
	}
	return item
}

// listRowJob adapts ListJobsPageRow to sqlc.Job so jobToResponse can stay the single mapper for job fields.
func listRowJob(row sqlc.ListJobsPageRow) sqlc.Job {
	return sqlc.Job{
		ID: row.ID, Name: row.Name, EventType: row.EventType, Payload: row.Payload,
		ScheduleType: row.ScheduleType, ScheduledAt: row.ScheduledAt, CronExpression: row.CronExpression,
		Timezone: row.Timezone, NextRunAt: row.NextRunAt, MaxAttempts: row.MaxAttempts,
		RetryDelaySeconds: row.RetryDelaySeconds, TimeoutSeconds: row.TimeoutSeconds,
		CreateIdempotencyKey: row.CreateIdempotencyKey, CreateRequestHash: row.CreateRequestHash,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
}
