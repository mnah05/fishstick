package database

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/fishstick/internal/config"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

// TxContext bounds transaction and request-scoped database work. A non-positive
// timeout leaves ctx unchanged. When the deadline fires, database/sql rolls
// back the open transaction and cancels in-flight statements.
func TxContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// applyServerTimeout sets a PostgreSQL session GUC unless the connection URL
// already provides it, so a URL parameter can override the config default.
func applyServerTimeout(params map[string]string, name string, timeout time.Duration) {
	if timeout <= 0 {
		return
	}
	if _, ok := params[name]; ok {
		return
	}
	ms := timeout.Milliseconds()
	if ms == 0 {
		ms = 1
	}
	params[name] = strconv.FormatInt(ms, 10)
}

// Preserve pgx's fatal-error handling and omit server details that can contain SQL.
func logLockErrors(logger *slog.Logger, next pgconn.PgErrorHandler) pgconn.PgErrorHandler {
	return func(conn *pgconn.PgConn, err *pgconn.PgError) bool {
		switch err.Code {
		case "55P03": // lock_timeout and NOWAIT share this SQLSTATE.
			logger.Warn("PostgreSQL lock unavailable", "sqlstate", err.Code, "backend_pid", conn.PID())
		case "40P01":
			logger.Error("PostgreSQL deadlock detected", "sqlstate", err.Code, "backend_pid", conn.PID())
		}
		return next(conn, err)
	}
}

// NewPostgres returns a shared connection pool after checking connectivity.
// The caller owns the pool and must close it during application shutdown.
func NewPostgres(ctx context.Context, cfg *config.Config) (*sql.DB, error) {
	db, err := OpenPostgres(cfg)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, cfg.DatabaseConnectTimeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return db, nil
}

// OpenPostgres configures a pool without dialing. Workers can retry first
// contact and later connection failures in the same polling loop.
func OpenPostgres(cfg *config.Config) (*sql.DB, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("postgres configuration: %w", err)
	}
	pgConfig, err := pgx.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse postgres configuration: %w", err)
	}
	// Apply the timeout to future connections as well as the initial ping.
	pgConfig.ConnectTimeout = cfg.DatabaseConnectTimeout
	// Bound statements, lock waits, and abandoned transactions on the server so
	// a stuck query cannot hold a pool connection or row locks forever.
	if pgConfig.RuntimeParams == nil {
		pgConfig.RuntimeParams = map[string]string{}
	}
	applyServerTimeout(pgConfig.RuntimeParams, "statement_timeout", cfg.DatabaseStatementTimeout)
	applyServerTimeout(pgConfig.RuntimeParams, "lock_timeout", cfg.DatabaseLockTimeout)
	applyServerTimeout(pgConfig.RuntimeParams, "idle_in_transaction_session_timeout", cfg.DatabaseIdleTxTimeout)
	pgConfig.OnPgError = logLockErrors(slog.Default(), pgConfig.OnPgError)
	db := stdlib.OpenDB(*pgConfig)

	db.SetMaxOpenConns(cfg.DatabaseMaxOpenConns)
	db.SetMaxIdleConns(cfg.DatabaseMaxIdleConns)
	db.SetConnMaxLifetime(cfg.DatabaseConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.DatabaseConnMaxIdleTime)
	return db, nil
}
