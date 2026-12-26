// Package execution defines snapshots used by the worker and pollers.
package execution

import (
	"database/sql"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Run captures the complete run state supplied to an event handler at claim time.
type Run struct {
	ID                    uuid.UUID
	JobID                 uuid.UUID
	RetryOfRunID          uuid.NullUUID
	ScheduledFor          time.Time
	TriggerSource         string
	TriggerIdempotencyKey sql.NullString
	TriggerRequestHash    sql.NullString
	EventTypeSnapshot     string
	PayloadSnapshot       json.RawMessage
	TimeoutSeconds        int32
	Status                string
	AttemptCount          int32
	MaxAttempts           int32
	WorkerID              sql.NullString
	FencingToken          int64
	LeaseExpiresAt        sql.NullTime
	HeartbeatAt           sql.NullTime
	RetryAt               sql.NullTime
	DeadlineAt            sql.NullTime
	StartedAt             sql.NullTime
	LastAttemptStartedAt  sql.NullTime
	FinishedAt            sql.NullTime
	CancelRequestedAt     sql.NullTime
	CancelledAt           sql.NullTime
	CancelReason          sql.NullString
	LastError             sql.NullString
	ExitCode              sql.NullInt32
	Result                sql.Null[[]byte]
	CreatedAt             time.Time
	UpdatedAt             time.Time
	RetryDelaySeconds     int32
}

// DueJob captures the fields copied into a scheduled run while the job is locked.
type DueJob struct {
	ID                uuid.UUID
	EventType         string
	Payload           json.RawMessage
	ScheduleType      string
	CronExpression    sql.NullString
	Timezone          string
	NextRunAt         sql.NullTime
	MaxAttempts       int32
	RetryDelaySeconds int32
	TimeoutSeconds    int32
}
