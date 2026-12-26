package job

import (
	"encoding/json"
	"fmt"
	"strings"
)

// NormalizePayload applies the default empty object and rejects invalid JSON.
func NormalizePayload(payload json.RawMessage) (json.RawMessage, error) {
	if len(payload) == 0 {
		return json.RawMessage(`{}`), nil
	}
	if !json.Valid(payload) {
		return nil, fmt.Errorf("payload must be valid JSON")
	}
	return payload, nil
}

// MergeJobUpdate overlays a PATCH-style body onto the stored job, including clearing schedule
// columns when switching to MANUAL or away from CRON.
func MergeJobUpdate(existing JobResponse, patch UpdateJobPayload) (JobResponse, error) {
	merged := existing
	if patch.Name != nil {
		merged.Name = strings.TrimSpace(*patch.Name)
	}
	if patch.EventType != nil {
		merged.EventType = strings.TrimSpace(*patch.EventType)
	}
	if len(patch.Payload) > 0 {
		payload, err := NormalizePayload(patch.Payload)
		if err != nil {
			return JobResponse{}, err
		}
		merged.Payload = payload
	}
	if patch.ScheduleType != nil {
		merged.ScheduleType = *patch.ScheduleType
		switch merged.ScheduleType {
		case ScheduleManual:
			merged.ScheduledAt = nil
			merged.CronExpression = nil
		case ScheduleOnce:
			merged.CronExpression = nil
		case ScheduleCron:
			merged.ScheduledAt = nil
		}
	}
	if patch.ScheduledAt.IsSet() {
		if patch.ScheduledAt.Clears() {
			merged.ScheduledAt = nil
		} else if t := patch.ScheduledAt.TimePtr(); t != nil {
			merged.ScheduledAt = t
		}
	}
	if patch.CronExpression != nil {
		merged.CronExpression = patch.CronExpression
	}
	if patch.Timezone != nil {
		merged.Timezone = TimezoneOrDefault(*patch.Timezone)
	}
	if patch.MaxAttempts != nil {
		merged.MaxAttempts = *patch.MaxAttempts
	}
	if patch.RetryDelaySeconds != nil {
		merged.RetryDelaySeconds = *patch.RetryDelaySeconds
	}
	if patch.TimeoutSeconds != nil {
		merged.TimeoutSeconds = *patch.TimeoutSeconds
	}
	return merged, nil
}

func (p UpdateJobPayload) ChangesSchedule() bool {
	return p.ScheduleType != nil || p.ScheduledAt.IsSet() || p.CronExpression != nil || p.Timezone != nil
}
