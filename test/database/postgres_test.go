package database_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fishstick/internal/config"
	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/testsupport"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestNewPostgresRejectsMissingConfig(t *testing.T) {
	db, err := database.NewPostgres(context.Background(), nil)
	if err == nil || db != nil {
		t.Fatalf("expected error and no pool, got pool %v, error %v", db, err)
	}
}

func TestPostgresIntegration(t *testing.T) {
	url := testsupport.DatabaseURL(t)
	cfg := &config.Config{
		DatabaseURL:              url,
		DatabaseMaxOpenConns:     2,
		DatabaseMaxIdleConns:     1,
		DatabaseConnMaxLifetime:  time.Minute,
		DatabaseConnMaxIdleTime:  time.Minute,
		DatabaseConnectTimeout:   5 * time.Second,
		DatabaseStatementTimeout: 7 * time.Second,
		DatabaseLockTimeout:      3 * time.Second,
		DatabaseIdleTxTimeout:    40 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := database.NewPostgres(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if got := db.Stats().MaxOpenConnections; got != cfg.DatabaseMaxOpenConns {
		t.Fatalf("max open connections = %d, want %d", got, cfg.DatabaseMaxOpenConns)
	}
	for name, want := range map[string]string{
		"statement_timeout":                   "7000",
		"lock_timeout":                        "3000",
		"idle_in_transaction_session_timeout": "40000",
	} {
		var got string
		if err := db.QueryRow(`SELECT setting FROM pg_settings WHERE name = $1`, name).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("%s = %q, want %q", name, got, want)
		}
	}
	healthy, err := sqlc.New(db).HealthCheck(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if healthy != 1 {
		t.Fatalf("health check = %d, want 1", healthy)
	}
}

func TestNewPostgresRejectsMalformedURL(t *testing.T) {
	cfg := &config.Config{
		DatabaseURL:            "postgres://localhost:invalid/database",
		DatabaseConnectTimeout: time.Second,
	}
	db, err := database.NewPostgres(context.Background(), cfg)
	if err == nil || db != nil {
		t.Fatalf("expected error and no pool, got pool %v, error %v", db, err)
	}
}

func TestNewPostgresHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := &config.Config{
		DatabaseURL:            "postgres://localhost:5432/database?sslmode=disable",
		DatabaseConnectTimeout: time.Second,
	}
	db, err := database.NewPostgres(ctx, cfg)
	if !errors.Is(err, context.Canceled) || db != nil {
		t.Fatalf("expected canceled error and no pool, got pool %v, error %v", db, err)
	}
}

func TestPostgresLockTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := database.NewPostgres(ctx, &config.Config{
		DatabaseURL: testsupport.DatabaseURL(t), DatabaseConnectTimeout: 3 * time.Second,
		DatabaseMaxOpenConns: 2, DatabaseMaxIdleConns: 2, DatabaseLockTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	holder, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	var key int64
	if err := holder.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&key); err != nil {
		t.Fatal(err)
	}
	const lock = "SELECT pg_advisory_xact_lock($1)"
	if _, err := holder.ExecContext(ctx, lock, key); err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, lock, key)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("expected lock timeout, got %v", err)
	}
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, lock, key); err != nil {
		t.Fatalf("lock after rollback: %v", err)
	}
}
