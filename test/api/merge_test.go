package api_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/fishstick/internal/model/job"
	"github.com/google/uuid"
)

func TestMergeJobUpdateOnceToCronClearsScheduledAt(t *testing.T) {
	t.Parallel()
	when := time.Now().Add(time.Hour)
	existing := job.JobResponse{
		ID:           uuid.NewString(),
		ScheduleType: job.ScheduleOnce,
		ScheduledAt:  &when,
		Timezone:     job.DefaultTimezone,
	}
	cron := "0 * * * *"
	merged, err := job.MergeJobUpdate(existing, job.UpdateJobPayload{
		ScheduleType:   strPtr(job.ScheduleCron),
		CronExpression: &cron,
	})
	if err != nil {
		t.Fatal(err)
	}
	if merged.ScheduledAt != nil {
		t.Fatalf("scheduled_at should be cleared, got %v", merged.ScheduledAt)
	}
	if _, err := job.ScheduleFromJob(merged).NextRun(time.Now()); err != nil {
		t.Fatal(err)
	}
}

func TestMergeJobUpdateExplicitNullScheduledAt(t *testing.T) {
	t.Parallel()
	when := time.Now().Add(time.Hour)
	existing := job.JobResponse{
		ID:           uuid.NewString(),
		ScheduleType: job.ScheduleOnce,
		ScheduledAt:  &when,
		Timezone:     job.DefaultTimezone,
	}
	var patch job.UpdateJobPayload
	if err := json.Unmarshal([]byte(`{"scheduled_at":null}`), &patch); err != nil {
		t.Fatal(err)
	}
	merged, err := job.MergeJobUpdate(existing, patch)
	if err != nil {
		t.Fatal(err)
	}
	if merged.ScheduledAt != nil {
		t.Fatal("expected scheduled_at cleared")
	}
}

func TestValidateScheduleRejectsInvalidTimezoneForManual(t *testing.T) {
	t.Parallel()
	_, err := job.Schedule{Type: job.ScheduleManual, Timezone: "Not/A_Zone"}.NextRun(time.Now())
	if err == nil {
		t.Fatal("expected timezone error")
	}
}

func strPtr(s string) *string { return &s }
