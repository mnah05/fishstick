package main

import (
	"os"
	"testing"
	"time"

	"github.com/fishstick/internal/config"
)

func TestNewSchedulerConfig(t *testing.T) {
	for _, key := range []string{"SCHEDULER_INTERVAL", "SCHEDULER_BATCH_SIZE", "SCHEDULER_SHUTDOWN_GRACE", "SCHEDULER_HEALTH_ADDRESS"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := config.NewSchedulerConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Interval != 5*time.Second || cfg.BatchSize != 100 || cfg.ShutdownGrace != 10*time.Second || cfg.HealthAddress != ":8081" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	tests := []struct {
		name, key, value string
	}{
		{"empty interval", "SCHEDULER_INTERVAL", ""},
		{"zero interval", "SCHEDULER_INTERVAL", "0s"},
		{"negative interval", "SCHEDULER_INTERVAL", "-1s"},
		{"invalid interval", "SCHEDULER_INTERVAL", "later"},
		{"empty batch", "SCHEDULER_BATCH_SIZE", ""},
		{"zero batch", "SCHEDULER_BATCH_SIZE", "0"},
		{"negative batch", "SCHEDULER_BATCH_SIZE", "-1"},
		{"invalid batch", "SCHEDULER_BATCH_SIZE", "many"},
		{"oversized batch", "SCHEDULER_BATCH_SIZE", "2147483648"},
		{"empty shutdown grace", "SCHEDULER_SHUTDOWN_GRACE", ""},
		{"zero shutdown grace", "SCHEDULER_SHUTDOWN_GRACE", "0s"},
		{"negative shutdown grace", "SCHEDULER_SHUTDOWN_GRACE", "-1s"},
		{"invalid shutdown grace", "SCHEDULER_SHUTDOWN_GRACE", "later"},
		{"empty health address", "SCHEDULER_HEALTH_ADDRESS", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := config.NewSchedulerConfig(); err == nil {
				t.Fatalf("expected %s=%q to be rejected", test.key, test.value)
			}
		})
	}

	t.Setenv("SCHEDULER_INTERVAL", "250ms")
	t.Setenv("SCHEDULER_BATCH_SIZE", "17")
	t.Setenv("SCHEDULER_SHUTDOWN_GRACE", "3s")
	t.Setenv("SCHEDULER_HEALTH_ADDRESS", "127.0.0.1:0")
	cfg, err = config.NewSchedulerConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Interval != 250*time.Millisecond || cfg.BatchSize != 17 || cfg.ShutdownGrace != 3*time.Second || cfg.HealthAddress != "127.0.0.1:0" {
		t.Fatalf("environment values not applied: %+v", cfg)
	}
}
