package config_test

import (
	"os"
	"testing"
	"time"

	"github.com/fishstick/internal/config"
)

func clearEnv(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWorkerConfigLeaseAndHeartbeatRules(t *testing.T) {
	clearEnv(t, "WORKER_LEASE_DURATION", "WORKER_HEARTBEAT_INTERVAL", "WORKER_SHUTDOWN_GRACE", "WORKER_STUB_DELAY", "WORKER_WORKER_ID")
	cfg, err := config.NewWorkerConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LeaseDuration != time.Minute || cfg.HeartbeatInterval != 15*time.Second || cfg.WorkerID != "worker-1" {
		t.Fatalf("unexpected worker defaults: %+v", cfg)
	}
	t.Setenv("WORKER_HEARTBEAT_INTERVAL", "60s")
	if _, err = config.NewWorkerConfig(); err == nil {
		t.Fatal("heartbeat interval equal to lease was accepted")
	}
}

func TestAPIConfigDefaultsOverridesAndValidation(t *testing.T) {
	keys := []string{
		"API_LISTEN_ADDRESS",
		"API_READ_HEADER_TIMEOUT",
		"API_READ_TIMEOUT",
		"API_WRITE_TIMEOUT",
		"API_IDLE_TIMEOUT",
		"API_SHUTDOWN_GRACE",
	}
	clearEnv(t, keys...)

	cfg, err := config.NewAPIConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddress != ":8080" ||
		cfg.ReadHeaderTimeout != 5*time.Second ||
		cfg.ReadTimeout != 10*time.Second ||
		cfg.WriteTimeout != 10*time.Second ||
		cfg.IdleTimeout != 60*time.Second ||
		cfg.ShutdownGrace != 10*time.Second {
		t.Fatalf("unexpected api defaults: %+v", cfg)
	}

	t.Setenv("API_LISTEN_ADDRESS", "127.0.0.1:9090")
	t.Setenv("API_READ_HEADER_TIMEOUT", "2s")
	t.Setenv("API_READ_TIMEOUT", "15s")
	t.Setenv("API_WRITE_TIMEOUT", "20s")
	t.Setenv("API_IDLE_TIMEOUT", "2m")
	t.Setenv("API_SHUTDOWN_GRACE", "30s")

	cfg, err = config.NewAPIConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddress != "127.0.0.1:9090" ||
		cfg.ReadHeaderTimeout != 2*time.Second ||
		cfg.ReadTimeout != 15*time.Second ||
		cfg.WriteTimeout != 20*time.Second ||
		cfg.IdleTimeout != 2*time.Minute ||
		cfg.ShutdownGrace != 30*time.Second {
		t.Fatalf("unexpected api overrides: %+v", cfg)
	}

	t.Setenv("API_LISTEN_ADDRESS", " ")
	if _, err = config.NewAPIConfig(); err == nil {
		t.Fatal("empty API_LISTEN_ADDRESS was accepted")
	}

	var nilCfg *config.APIConfig
	if err = nilCfg.Validate(); err == nil {
		t.Fatal("nil APIConfig was accepted")
	}

	valid := config.APIConfig{
		ListenAddress:     ":8080",
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		ShutdownGrace:     10 * time.Second,
	}
	cases := []struct {
		name   string
		mutate func(*config.APIConfig)
	}{
		{"blank listen address", func(c *config.APIConfig) { c.ListenAddress = "   " }},
		{"zero read header timeout", func(c *config.APIConfig) { c.ReadHeaderTimeout = 0 }},
		{"negative read timeout", func(c *config.APIConfig) { c.ReadTimeout = -time.Second }},
		{"zero write timeout", func(c *config.APIConfig) { c.WriteTimeout = 0 }},
		{"negative idle timeout", func(c *config.APIConfig) { c.IdleTimeout = -time.Second }},
		{"zero shutdown grace", func(c *config.APIConfig) { c.ShutdownGrace = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := valid
			tc.mutate(&candidate)
			if err := candidate.Validate(); err == nil {
				t.Fatalf("%s was accepted", tc.name)
			}
		})
	}
}
