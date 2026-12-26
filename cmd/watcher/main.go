package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/fishstick/internal/config"
	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/process"
	"github.com/fishstick/internal/service/watcher"
)

func main() {
	// [1] Load database and watcher settings, then prepare structured logging.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	dbCfg, err := config.NewServiceConfig("watcher")
	if err != nil {
		logger.Error("load database config", "error", err)
		os.Exit(1)
	}
	cfg, err := config.NewWatcherConfig()
	if err != nil {
		logger.Error("load watcher config", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// [2] Open PostgreSQL; the shared context also allows shutdown to cancel startup work.
	db, err := database.NewPostgres(ctx, dbCfg)
	if err != nil {
		logger.Error("connect database", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	// [3] Poll until shutdown; the poller also serves health and drains in-flight work.
	svc := watcher.NewService(db, dbCfg.DatabaseTxTimeout)
	err = process.RunPoller(ctx, db, logger, process.PollerConfig{
		Name: "watcher", Interval: cfg.Interval, BatchSize: cfg.BatchSize,
		ShutdownGrace: cfg.ShutdownGrace, HealthAddress: cfg.HealthAddress,
	}, svc.ProcessBatch, func(count int, err error) {
		if err != nil && ctx.Err() == nil {
			logger.Error("lease watcher poll failed", "error", err)
		}
		if count > 0 {
			logger.Info("expired runs recovered", "count", count)
		}
	})
	if err != nil {
		logger.Error("lease watcher stopped", "error", err)
	}
}
