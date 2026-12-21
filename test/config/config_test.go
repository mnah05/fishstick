package config_test

import (
	"github.com/fishstick/internal/config"
	"os"
	"strings"
	"testing"
	"time"
)

func cleanDatabaseEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"DATABASE_URL", "DATABASE_MAX_OPEN_CONNS", "DATABASE_MAX_IDLE_CONNS",
		"DATABASE_CONN_MAX_LIFETIME", "DATABASE_CONN_MAX_IDLE_TIME", "DATABASE_CONNECT_TIMEOUT",
		"DATABASE_STATEMENT_TIMEOUT", "DATABASE_LOCK_TIMEOUT", "DATABASE_IDLE_TX_TIMEOUT", "DATABASE_TX_TIMEOUT",
	} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNewConfigDefaults(t *testing.T) {
	cleanDatabaseEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost/fishstick")
	cfg, err := config.NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	want := config.Config{
		DatabaseURL:              "postgres://localhost/fishstick",
		DatabaseMaxOpenConns:     25,
		DatabaseMaxIdleConns:     5,
		DatabaseConnMaxLifetime:  30 * time.Minute,
		DatabaseConnMaxIdleTime:  5 * time.Minute,
		DatabaseConnectTimeout:   5 * time.Second,
		DatabaseStatementTimeout: 10 * time.Second,
		DatabaseLockTimeout:      5 * time.Second,
		DatabaseIdleTxTimeout:    30 * time.Second,
		DatabaseTxTimeout:        15 * time.Second,
	}
	if *cfg != want {
		t.Fatalf("configuration = %+v, want %+v", cfg, want)
	}
}

func TestNewConfigOverrides(t *testing.T) {
	cleanDatabaseEnv(t)
	for key, value := range map[string]string{
		"DATABASE_URL":                "postgres://localhost/custom",
		"DATABASE_MAX_OPEN_CONNS":     "12",
		"DATABASE_MAX_IDLE_CONNS":     "3",
		"DATABASE_CONN_MAX_LIFETIME":  "1h",
		"DATABASE_CONN_MAX_IDLE_TIME": "90s",
		"DATABASE_CONNECT_TIMEOUT":    "250ms",
		"DATABASE_STATEMENT_TIMEOUT":  "2s",
		"DATABASE_LOCK_TIMEOUT":       "1s",
		"DATABASE_IDLE_TX_TIMEOUT":    "45s",
		"DATABASE_TX_TIMEOUT":         "3s",
	} {
		t.Setenv(key, value)
	}
	cfg, err := config.NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	want := config.Config{
		DatabaseURL:              "postgres://localhost/custom",
		DatabaseMaxOpenConns:     12,
		DatabaseMaxIdleConns:     3,
		DatabaseConnMaxLifetime:  time.Hour,
		DatabaseConnMaxIdleTime:  90 * time.Second,
		DatabaseConnectTimeout:   250 * time.Millisecond,
		DatabaseStatementTimeout: 2 * time.Second,
		DatabaseLockTimeout:      time.Second,
		DatabaseIdleTxTimeout:    45 * time.Second,
		DatabaseTxTimeout:        3 * time.Second,
	}
	if *cfg != want {
		t.Fatalf("configuration = %+v, want %+v", cfg, want)
	}
}

func TestNewConfigRejectsInvalidValues(t *testing.T) {
	for _, tt := range []struct{ key, value, message string }{
		{"DATABASE_URL", " ", "DATABASE_URL"},
		{"DATABASE_MAX_OPEN_CONNS", "many", "decode configuration"},
		{"DATABASE_MAX_OPEN_CONNS", "", "decode configuration"},
		{"DATABASE_MAX_IDLE_CONNS", "-1", "must not be negative"},
		{"DATABASE_MAX_IDLE_CONNS", "26", "must not exceed"},
		{"DATABASE_CONN_MAX_LIFETIME", "forever", "decode configuration"},
		{"DATABASE_CONN_MAX_LIFETIME", "-1s", "DATABASE_CONN_MAX_LIFETIME"},
		{"DATABASE_CONN_MAX_IDLE_TIME", "-1s", "DATABASE_CONN_MAX_IDLE_TIME"},
		{"DATABASE_CONNECT_TIMEOUT", "0s", "DATABASE_CONNECT_TIMEOUT"},
		{"DATABASE_CONNECT_TIMEOUT", "-1s", "DATABASE_CONNECT_TIMEOUT"},
		{"DATABASE_STATEMENT_TIMEOUT", "forever", "decode configuration"},
		{"DATABASE_STATEMENT_TIMEOUT", "-1s", "DATABASE_STATEMENT_TIMEOUT"},
		{"DATABASE_LOCK_TIMEOUT", "-1s", "DATABASE_LOCK_TIMEOUT"},
		{"DATABASE_IDLE_TX_TIMEOUT", "-1s", "DATABASE_IDLE_TX_TIMEOUT"},
		{"DATABASE_TX_TIMEOUT", "-1s", "DATABASE_TX_TIMEOUT"},
	} {
		t.Run(tt.key+"="+tt.value, func(t *testing.T) {
			cleanDatabaseEnv(t)
			t.Setenv("DATABASE_URL", "postgres://localhost/fishstick")
			t.Setenv(tt.key, tt.value)
			cfg, err := config.NewConfig()
			if err == nil || !strings.Contains(err.Error(), tt.message) || cfg != nil {
				t.Fatalf("config.NewConfig() = (%+v, %v), want nil config and %q error", cfg, err, tt.message)
			}
		})
	}
}

func TestValidateZeroPoolSettings(t *testing.T) {
	cfg := config.Config{DatabaseURL: "postgres://localhost/fishstick", DatabaseConnectTimeout: time.Second}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("zero pool settings should preserve database/sql semantics: %v", err)
	}
	var absent *config.Config
	if err := absent.Validate(); err == nil {
		t.Fatal("nil config must be rejected")
	}
}

func TestNewWatcherConfigDefaultsAndValidation(t *testing.T) {
	for _, key := range []string{"WATCHER_INTERVAL", "WATCHER_BATCH_SIZE", "WATCHER_SHUTDOWN_GRACE", "WATCHER_HEALTH_ADDRESS"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := config.NewWatcherConfig()
	if err != nil {
		t.Fatal(err)
	}
	want := config.WatcherConfig{Interval: 5 * time.Second, BatchSize: 100, ShutdownGrace: 10 * time.Second, HealthAddress: ":8082"}
	if *cfg != want {
		t.Fatalf("configuration = %+v, want %+v", cfg, want)
	}
	for _, tt := range []struct{ key, value, message string }{
		{"WATCHER_INTERVAL", "0s", "WATCHER_INTERVAL"},
		{"WATCHER_BATCH_SIZE", "0", "WATCHER_BATCH_SIZE"},
		{"WATCHER_SHUTDOWN_GRACE", "-1s", "WATCHER_SHUTDOWN_GRACE"},
		{"WATCHER_HEALTH_ADDRESS", " ", "WATCHER_HEALTH_ADDRESS"},
	} {
		t.Run(tt.key, func(t *testing.T) {
			t.Setenv(tt.key, tt.value)
			got, err := config.NewWatcherConfig()
			if err == nil || got != nil || !strings.Contains(err.Error(), tt.message) {
				t.Fatalf("NewWatcherConfig() = (%+v, %v), want error containing %q", got, err, tt.message)
			}
		})
	}
}

func TestServicePoolLimits(t *testing.T) {
	cleanDatabaseEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost/fishstick")
	t.Setenv("DATABASE_MAX_OPEN_CONNS", "15")
	t.Setenv("DATABASE_MAX_IDLE_CONNS", "2")
	for _, service := range []string{"api", "scheduler", "watcher", "relay", "worker"} {
		t.Run(service, func(t *testing.T) {
			prefix := strings.ToUpper(service) + "_DATABASE_"
			t.Setenv(prefix+"MAX_OPEN_CONNS", "4")
			t.Setenv(prefix+"MAX_IDLE_CONNS", "1")
			cfg, err := config.NewServiceConfig(service)
			if err != nil || cfg.DatabaseMaxOpenConns != 4 || cfg.DatabaseMaxIdleConns != 1 {
				t.Fatalf("service limits not applied: %v", err)
			}
			shared, err := config.NewConfig()
			if err != nil || shared.DatabaseMaxOpenConns != 15 || shared.DatabaseMaxIdleConns != 2 {
				t.Fatalf("shared limits changed: %v", err)
			}
			for _, value := range []string{"", "bad", "-1", "5"} {
				t.Setenv(prefix+"MAX_IDLE_CONNS", value)
				if _, err := config.NewServiceConfig(service); err == nil {
					t.Errorf("accepted idle limit %q", value)
				}
			}
		})
	}
	if _, err := config.NewServiceConfig("unknown"); err == nil {
		t.Error("accepted unknown service")
	}
}
