package run

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/fishstick/internal/model/page"
	"github.com/fishstick/internal/model/validation"
	"github.com/fishstick/internal/runstatus"
	"github.com/google/uuid"
)

// ListJobRunsResponse is a page of runs (newest first by run id).
type ListJobRunsResponse struct {
	Data       []RunResponse `json:"data"`
	NextCursor *string       `json:"next_cursor,omitempty"`
}

// CancelRunPayload is an optional JSON body for POST /v1/cancel_run/:run_id.
type CancelRunPayload struct {
	Reason *string `json:"reason"`
}

// RunResponse exposes execution state without internal fencing or idempotency fields.
type RunResponse struct {
	ID                   string          `json:"id"`
	JobID                string          `json:"job_id"`
	RetryOfRunID         *string         `json:"retry_of_run_id"`
	TriggerSource        string          `json:"trigger_source"`
	ScheduledFor         time.Time       `json:"scheduled_for"`
	EventType            string          `json:"event_type"`
	Payload              json.RawMessage `json:"payload"`
	TimeoutSeconds       int32           `json:"timeout_seconds"`
	Status               string          `json:"status"`
	AttemptCount         int32           `json:"attempt_count"`
	MaxAttempts          int32           `json:"max_attempts"`
	WorkerID             *string         `json:"worker_id"`
	LeaseExpiresAt       *time.Time      `json:"lease_expires_at"`
	HeartbeatAt          *time.Time      `json:"heartbeat_at"`
	RetryAt              *time.Time      `json:"retry_at"`
	DeadlineAt           *time.Time      `json:"deadline_at"`
	StartedAt            *time.Time      `json:"started_at"`
	LastAttemptStartedAt *time.Time      `json:"last_attempt_started_at"`
	FinishedAt           *time.Time      `json:"finished_at"`
	CancelRequestedAt    *time.Time      `json:"cancel_requested_at"`
	CancelledAt          *time.Time      `json:"cancelled_at"`
	CancelReason         *string         `json:"cancel_reason"`
	LastError            *string         `json:"last_error"`
	ExitCode             *int32          `json:"exit_code"`
	Result               json.RawMessage `json:"result"`
	CreatedAt            time.Time       `json:"created_at"`
	UpdatedAt            time.Time       `json:"updated_at"`
}

type ListRunsQuery struct {
	page.Page
	JobID                            *uuid.UUID
	Status, TriggerSource, EventType string
}

func (q ListRunsQuery) Validate() error {
	if q.Status != "" && !runstatus.Valid(q.Status) {
		return errors.New("status must be a valid run status")
	}
	if q.TriggerSource != "" && q.TriggerSource != "MANUAL" && q.TriggerSource != "SCHEDULED" {
		return errors.New("trigger_source must be MANUAL or SCHEDULED")
	}
	return validation.Text(q.EventType)
}

func (p CancelRunPayload) Validate() error {
	if p.Reason != nil {
		return validation.Text(*p.Reason)
	}
	return nil
}
