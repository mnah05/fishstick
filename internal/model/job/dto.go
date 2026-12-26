package job

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/fishstick/internal/model/page"
	"github.com/fishstick/internal/model/validation"
)

// CreateJobPayload is the JSON body for POST /v1/job/create.
type CreateJobPayload struct {
	Name              string          `json:"name" validate:"required,notblank"`
	EventType         string          `json:"event_type" validate:"required,notblank"`
	Payload           json.RawMessage `json:"payload"`
	ScheduleType      string          `json:"schedule_type" validate:"required"`
	ScheduledAt       *time.Time      `json:"scheduled_at,omitempty"`
	CronExpression    *string         `json:"cron_expression,omitempty"`
	Timezone          string          `json:"timezone,omitempty"`
	MaxAttempts       *int32          `json:"max_attempts,omitempty" validate:"omitempty,gt=0"`
	RetryDelaySeconds *int32          `json:"retry_delay_seconds,omitempty" validate:"omitempty,gte=0"`
	TimeoutSeconds    *int32          `json:"timeout_seconds,omitempty" validate:"omitempty,gt=0"`
}

// UpdateJobPayload is a partial body for POST /v1/job/update/{job_id}.
// Pointer fields mean "omit field = no change"; present fields replace stored values.
type UpdateJobPayload struct {
	Name              *string         `json:"name,omitempty" validate:"omitempty,notblank"`
	EventType         *string         `json:"event_type,omitempty" validate:"omitempty,notblank"`
	Payload           json.RawMessage `json:"payload,omitempty"`
	ScheduleType      *string         `json:"schedule_type,omitempty"`
	ScheduledAt       OptionalTime    `json:"scheduled_at"`
	CronExpression    *string         `json:"cron_expression,omitempty"`
	Timezone          *string         `json:"timezone,omitempty"`
	MaxAttempts       *int32          `json:"max_attempts,omitempty" validate:"omitempty,gt=0"`
	RetryDelaySeconds *int32          `json:"retry_delay_seconds,omitempty" validate:"omitempty,gte=0"`
	TimeoutSeconds    *int32          `json:"timeout_seconds,omitempty" validate:"omitempty,gt=0"`
}

// --- Response DTOs (JSON out) -------------------------------------------------
// Separate from sqlc.Job so API shape stays stable even if DB columns change.

// JobResponse is the job record returned by create, update, and nested in get/list.
type JobResponse struct {
	ID                string          `json:"id"`
	Name              string          `json:"name"`
	EventType         string          `json:"event_type"`
	Payload           json.RawMessage `json:"payload"`
	ScheduleType      string          `json:"schedule_type"`
	ScheduledAt       *time.Time      `json:"scheduled_at"`
	CronExpression    *string         `json:"cron_expression"`
	Timezone          string          `json:"timezone"`
	NextRunAt         *time.Time      `json:"next_run_at"`
	MaxAttempts       int32           `json:"max_attempts"`
	RetryDelaySeconds int32           `json:"retry_delay_seconds"`
	TimeoutSeconds    int32           `json:"timeout_seconds"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

// LatestRunSummary is the full latest-run block on GET /v1/job/get/{job_id}.
type LatestRunSummary struct {
	ID           string     `json:"id"`
	Status       string     `json:"status"`
	AttemptCount int32      `json:"attempt_count"`
	ScheduledFor time.Time  `json:"scheduled_for"`
	StartedAt    *time.Time `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at"`
	LastError    *string    `json:"last_error"`
}

// LatestRunBrief is a smaller latest-run snippet on list pages to avoid huge payloads.
type LatestRunBrief struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

// GetJobResponse adds execution context (latest run + counts by status) on top of the job.
type GetJobResponse struct {
	JobResponse
	LatestRun *LatestRunSummary `json:"latest_run"`
	RunCounts map[string]int64  `json:"run_counts"`
}

// ListJobItem is one row in GET /v1/job/list.
type ListJobItem struct {
	JobResponse
	LatestRun *LatestRunBrief `json:"latest_run,omitempty"`
}

// ListJobsResponse wraps a page of jobs; NextCursor is set when more pages exist.
type ListJobsResponse struct {
	Data       []ListJobItem `json:"data"`
	NextCursor *string       `json:"next_cursor,omitempty"`
}

type ListJobsQuery struct {
	page.Page
	ScheduleType, EventType string
}

func (q ListJobsQuery) Validate() error {
	if q.ScheduleType != "" && !isValidScheduleType(q.ScheduleType) {
		return errors.New("schedule_type must be MANUAL, ONCE, or CRON")
	}
	return validation.Text(q.EventType)
}

// Leave room for UUIDs and tuple overhead in composite PostgreSQL indexes.
const MaxIndexedBytes = 2048

func (p CreateJobPayload) Validate() error {
	if err := validation.Validate(p); err != nil {
		return err
	}
	if err := validation.Text(p.Name, p.EventType, p.Timezone); err != nil {
		return err
	}
	return validation.Payload(p.Payload)
}

func (p UpdateJobPayload) Validate() error {
	if err := validation.Validate(p); err != nil {
		return err
	}
	for _, s := range []*string{p.Name, p.EventType, p.Timezone} {
		if s != nil {
			if err := validation.Text(*s); err != nil {
				return err
			}
		}
	}
	if p.EventType != nil && len(strings.TrimSpace(*p.EventType)) > MaxIndexedBytes {
		return errors.New("event_type must not exceed 2048 bytes")
	}
	return validation.Payload(p.Payload)
}
