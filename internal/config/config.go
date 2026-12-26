package config

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/v2"
)

type Config struct {
	DatabaseURL             string        `koanf:"database_url"`
	DatabaseMaxOpenConns    int           `koanf:"database_max_open_conns"`
	DatabaseMaxIdleConns    int           `koanf:"database_max_idle_conns"`
	DatabaseConnMaxLifetime time.Duration `koanf:"database_conn_max_lifetime"`
	DatabaseConnMaxIdleTime time.Duration `koanf:"database_conn_max_idle_time"`
	DatabaseConnectTimeout  time.Duration `koanf:"database_connect_timeout"`
	// Server-side GUCs applied to every new connection. Zero disables the limit.
	DatabaseStatementTimeout time.Duration `koanf:"database_statement_timeout"`
	DatabaseLockTimeout      time.Duration `koanf:"database_lock_timeout"`
	DatabaseIdleTxTimeout    time.Duration `koanf:"database_idle_tx_timeout"`
	// Client-side deadline for a transaction or request-scoped database unit of
	// work. Zero disables the deadline.
	DatabaseTxTimeout time.Duration `koanf:"database_tx_timeout"`
}

// PollingConfig contains the settings shared by database polling processes.
type PollingConfig struct {
	Interval      time.Duration `koanf:"interval"`
	BatchSize     int           `koanf:"batch_size"`
	ShutdownGrace time.Duration `koanf:"shutdown_grace"`
	HealthAddress string        `koanf:"health_address"`
}

// SchedulerConfig and WatcherConfig keep independent process configuration
// types while sharing the same polling settings.
type SchedulerConfig PollingConfig
type WatcherConfig PollingConfig

type WorkerConfig struct {
	LeaseDuration     time.Duration `koanf:"lease_duration"`
	HeartbeatInterval time.Duration `koanf:"heartbeat_interval"`
	ShutdownGrace     time.Duration `koanf:"shutdown_grace"`
	StubDelay         time.Duration `koanf:"stub_delay"`
	WorkerID          string        `koanf:"worker_id"`
}

// APIConfig holds HTTP server settings for the API process.
type APIConfig struct {
	ListenAddress     string        `koanf:"listen_address"`
	ReadHeaderTimeout time.Duration `koanf:"read_header_timeout"`
	ReadTimeout       time.Duration `koanf:"read_timeout"`
	WriteTimeout      time.Duration `koanf:"write_timeout"`
	IdleTimeout       time.Duration `koanf:"idle_timeout"`
	ShutdownGrace     time.Duration `koanf:"shutdown_grace"`
}

var apiDefaultValues = map[string]any{
	"listen_address":      ":8080",
	"read_header_timeout": "5s",
	"read_timeout":        "10s",
	"write_timeout":       "10s",
	"idle_timeout":        "60s",
	"shutdown_grace":      "10s",
}

// NewAPIConfig loads API defaults and overrides them with API_* environment
// variables through Koanf.
func NewAPIConfig() (*APIConfig, error) {
	cfg := &APIConfig{}
	err := loadProcessConfig("API_", apiDefaultValues, cfg)
	if err == nil {
		err = cfg.Validate()
	}
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate also checks API configurations constructed directly by callers.
func (c *APIConfig) Validate() error {
	if c == nil {
		return fmt.Errorf("api configuration is required")
	}
	if strings.TrimSpace(c.ListenAddress) == "" {
		return fmt.Errorf("API_LISTEN_ADDRESS must not be empty")
	}
	if c.ReadHeaderTimeout <= 0 {
		return fmt.Errorf("API_READ_HEADER_TIMEOUT must be positive")
	}
	if c.ReadTimeout <= 0 {
		return fmt.Errorf("API_READ_TIMEOUT must be positive")
	}
	if c.WriteTimeout <= 0 {
		return fmt.Errorf("API_WRITE_TIMEOUT must be positive")
	}
	if c.IdleTimeout <= 0 {
		return fmt.Errorf("API_IDLE_TIMEOUT must be positive")
	}
	if c.ShutdownGrace <= 0 {
		return fmt.Errorf("API_SHUTDOWN_GRACE must be positive")
	}
	return nil
}

func loadProcessConfig(prefix string, defaults map[string]any, out any) error {
	return loadConfig(prefix,
		func(key string) string { return strings.ToLower(strings.TrimPrefix(key, prefix)) },
		func(key string) string { return prefix + strings.ToUpper(key) },
		defaults, out)
}

func loadConfig(prefix string, transformKey, environmentName func(string) string, defaults map[string]any, out any) error {
	k := koanf.New(".")
	if err := k.Load(confmap.Provider(defaults, "."), nil); err != nil {
		return fmt.Errorf("load %s configuration defaults: %w", strings.TrimSuffix(prefix, "_"), err)
	}
	if err := k.Load(env.Provider(prefix, ".", transformKey), nil); err != nil {
		return fmt.Errorf("load %s environment configuration: %w", strings.TrimSuffix(prefix, "_"), err)
	}
	for key := range defaults {
		if value, ok := k.Get(key).(string); ok && strings.TrimSpace(value) == "" {
			return fmt.Errorf("decode configuration: %s must not be empty", environmentName(key))
		}
	}
	if err := k.Unmarshal("", out); err != nil {
		return fmt.Errorf("decode configuration: %w", err)
	}
	return nil
}

func NewWorkerConfig() (*WorkerConfig, error) {
	c := &WorkerConfig{}
	defaults := map[string]any{
		"lease_duration":     "60s",
		"heartbeat_interval": "15s",
		"shutdown_grace":     "30s",
		"stub_delay":         "0s",
		"worker_id":          "worker-1",
	}
	err := loadProcessConfig("WORKER_", defaults, c)
	if err == nil && (c.LeaseDuration <= 0 || c.HeartbeatInterval <= 0 || c.HeartbeatInterval >= c.LeaseDuration || c.ShutdownGrace <= 0 || c.StubDelay < 0 || c.WorkerID == "") {
		err = fmt.Errorf("invalid worker configuration")
	}
	return c, err
}

// defaultValues are the only defaults; the empty-override check below iterates
// the same keys so adding a setting cannot forget one.
var defaultValues = map[string]any{
	"database_max_open_conns":     25,
	"database_max_idle_conns":     5,
	"database_conn_max_lifetime":  "30m",
	"database_conn_max_idle_time": "5m",
	"database_connect_timeout":    "5s",
	"database_statement_timeout":  "10s",
	"database_lock_timeout":       "5s",
	"database_idle_tx_timeout":    "30s",
	"database_tx_timeout":         "15s",
}

func pollingDefaults(healthAddress string) map[string]any {
	return map[string]any{
		"interval":       "5s",
		"batch_size":     100,
		"shutdown_grace": "10s",
		"health_address": healthAddress,
	}
}

var schedulerDefaultValues = pollingDefaults(":8081")

// NewSchedulerConfig loads scheduler defaults and overrides them with
// SCHEDULER_* environment variables through Koanf.
func NewSchedulerConfig() (*SchedulerConfig, error) {
	cfg := &SchedulerConfig{}
	err := loadProcessConfig("SCHEDULER_", schedulerDefaultValues, cfg)
	if err == nil {
		err = cfg.Validate()
	}
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate also checks scheduler configurations constructed by callers.
func (c *SchedulerConfig) Validate() error {
	if c == nil {
		return fmt.Errorf("scheduler configuration is required")
	}
	return validatePollConfig("SCHEDULER", c.Interval, c.BatchSize, c.ShutdownGrace, c.HealthAddress)
}

var watcherDefaultValues = pollingDefaults(":8082")

// NewWatcherConfig loads watcher defaults followed by WATCHER_* overrides.
func NewWatcherConfig() (*WatcherConfig, error) {
	cfg := &WatcherConfig{}
	err := loadProcessConfig("WATCHER_", watcherDefaultValues, cfg)
	if err == nil {
		err = cfg.Validate()
	}
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate also checks watcher configurations constructed directly by callers.
func (c *WatcherConfig) Validate() error {
	if c == nil {
		return fmt.Errorf("watcher configuration is required")
	}
	return validatePollConfig("WATCHER", c.Interval, c.BatchSize, c.ShutdownGrace, c.HealthAddress)
}

func validatePollConfig(prefix string, interval time.Duration, batchSize int, shutdownGrace time.Duration, healthAddress string) error {
	if interval <= 0 {
		return fmt.Errorf("%s_INTERVAL must be positive", prefix)
	}
	if batchSize <= 0 || int64(batchSize) > math.MaxInt32 {
		return fmt.Errorf("%s_BATCH_SIZE must be a positive 32-bit integer", prefix)
	}
	if shutdownGrace <= 0 {
		return fmt.Errorf("%s_SHUTDOWN_GRACE must be positive", prefix)
	}
	if strings.TrimSpace(healthAddress) == "" {
		return fmt.Errorf("%s_HEALTH_ADDRESS must not be empty", prefix)
	}
	return nil
}

// NewServiceConfig applies process-specific pool limits over shared defaults.
func NewServiceConfig(service string) (*Config, error) {
	switch service {
	case "api", "scheduler", "watcher", "worker":
	default:
		return nil, fmt.Errorf("unknown database service %q", service)
	}
	cfg, err := NewConfig()
	if err != nil {
		return nil, err
	}
	prefix := strings.ToUpper(service) + "_DATABASE_"
	var limits struct {
		Open int `koanf:"max_open_conns"`
		Idle int `koanf:"max_idle_conns"`
	}
	defaults := map[string]any{
		"max_open_conns": cfg.DatabaseMaxOpenConns,
		"max_idle_conns": cfg.DatabaseMaxIdleConns,
	}
	if err := loadProcessConfig(prefix, defaults, &limits); err != nil {
		return nil, err
	}
	cfg.DatabaseMaxOpenConns, cfg.DatabaseMaxIdleConns = limits.Open, limits.Idle
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%s pool: %w", service, err)
	}
	return cfg, nil
}

// NewConfig loads defaults followed by DATABASE_* environment overrides.
func NewConfig() (*Config, error) {
	cfg := &Config{}
	if err := loadConfig("DATABASE_", strings.ToLower, strings.ToUpper, defaultValues, cfg); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate also checks configurations constructed directly by callers.
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("configuration is required")
	}
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.DatabaseMaxOpenConns < 0 || c.DatabaseMaxIdleConns < 0 {
		return fmt.Errorf("database connection limits must not be negative")
	}
	if c.DatabaseMaxOpenConns > 0 && c.DatabaseMaxIdleConns > c.DatabaseMaxOpenConns {
		return fmt.Errorf("DATABASE_MAX_IDLE_CONNS must not exceed DATABASE_MAX_OPEN_CONNS")
	}
	if c.DatabaseConnMaxLifetime < 0 {
		return fmt.Errorf("DATABASE_CONN_MAX_LIFETIME must not be negative")
	}
	if c.DatabaseConnMaxIdleTime < 0 {
		return fmt.Errorf("DATABASE_CONN_MAX_IDLE_TIME must not be negative")
	}
	if c.DatabaseConnectTimeout <= 0 {
		return fmt.Errorf("DATABASE_CONNECT_TIMEOUT must be positive")
	}
	if c.DatabaseStatementTimeout < 0 {
		return fmt.Errorf("DATABASE_STATEMENT_TIMEOUT must not be negative")
	}
	if c.DatabaseLockTimeout < 0 {
		return fmt.Errorf("DATABASE_LOCK_TIMEOUT must not be negative")
	}
	if c.DatabaseIdleTxTimeout < 0 {
		return fmt.Errorf("DATABASE_IDLE_TX_TIMEOUT must not be negative")
	}
	if c.DatabaseTxTimeout < 0 {
		return fmt.Errorf("DATABASE_TX_TIMEOUT must not be negative")
	}
	return nil
}
