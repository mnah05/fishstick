package api_test

import (
	"strings"
	"testing"
	"time"

	"github.com/fishstick/internal/model/job"
)

func TestValidateSchedule(t *testing.T) {
	t.Parallel()
	future := time.Now().Add(time.Hour)
	cron := "0 * * * *"
	past := time.Now().Add(-time.Hour)

	for _, test := range []struct {
		name    string
		req     job.CreateJobPayload
		wantErr string
	}{
		{
			name: "manual ok",
			req:  job.CreateJobPayload{ScheduleType: job.ScheduleManual},
		},
		{
			name:    "manual rejects scheduled_at",
			req:     job.CreateJobPayload{ScheduleType: job.ScheduleManual, ScheduledAt: &future},
			wantErr: "scheduled_at must be omitted",
		},
		{
			name: "once ok",
			req:  job.CreateJobPayload{ScheduleType: job.ScheduleOnce, ScheduledAt: &future},
		},
		{
			name:    "once requires future scheduled_at",
			req:     job.CreateJobPayload{ScheduleType: job.ScheduleOnce, ScheduledAt: &past},
			wantErr: "future",
		},
		{
			name: "cron ok with default timezone",
			req:  job.CreateJobPayload{ScheduleType: job.ScheduleCron, CronExpression: &cron},
		},
		{
			name:    "cron requires expression",
			req:     job.CreateJobPayload{ScheduleType: job.ScheduleCron, Timezone: "America/New_York"},
			wantErr: "cron_expression is required",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := job.ScheduleFromCreate(test.req).NextRun(time.Now())
			if test.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, test.wantErr)
			}
		})
	}
}

func TestTimezoneOrDefault(t *testing.T) {
	t.Parallel()
	if got := job.TimezoneOrDefault(""); got != job.DefaultTimezone {
		t.Fatalf("got %q, want %q", got, job.DefaultTimezone)
	}
}
