package dlq

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/fishstick/internal/model/page"
	"github.com/google/uuid"
)

type DeadLetterResponse struct {
	RunID            string     `json:"run_id"`
	JobID            string     `json:"job_id"`
	FailureReason    string     `json:"failure_reason"`
	LastError        *string    `json:"last_error"`
	AttemptCount     int32      `json:"attempt_count"`
	FailedAt         time.Time  `json:"failed_at"`
	ResolutionStatus string     `json:"resolution_status"`
	ResolvedAt       *time.Time `json:"resolved_at"`
	RetryRunID       *string    `json:"retry_run_id"`
}

type DeadLetterListResponse struct {
	Data       []DeadLetterResponse `json:"data"`
	NextCursor *string              `json:"next_cursor,omitempty"`
}

type ListDeadLettersQuery struct {
	Limit            int32
	ResolutionStatus string
	JobID, RunID     *uuid.UUID
	Cursor           *time.Time
	CursorRunID      *uuid.UUID
}

func (q ListDeadLettersQuery) Validate() error {
	switch q.ResolutionStatus {
	case "", "OPEN", "RETRIED", "RESOLVED":
		return nil
	default:
		return fmt.Errorf("resolution_status must be OPEN, RETRIED, or RESOLVED")
	}
}

func ParseLimit(raw string) (int32, error) {
	if raw == "" {
		return page.DefaultLimit, nil
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || n < 1 || n > int64(page.MaxLimit) {
		return 0, fmt.Errorf("limit must be a positive integer no greater than 100")
	}
	return int32(n), nil
}

func EncodeCursor(row DeadLetterResponse) string {
	raw := row.FailedAt.UTC().Format(time.RFC3339Nano) + "|" + row.RunID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func ParseCursor(raw string) (time.Time, uuid.UUID, error) {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("cursor must be valid")
	}
	parts := strings.SplitN(string(b), "|", 2)
	if len(parts) != 2 {
		return time.Time{}, uuid.Nil, fmt.Errorf("cursor must be valid")
	}
	t, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("cursor must be valid")
	}
	id, err := uuid.Parse(parts[1])
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("cursor must be valid")
	}
	return t, id, nil
}
