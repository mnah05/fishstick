package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fishstick/internal/config"
	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/process"
	"github.com/fishstick/internal/service/scheduler"
)

func main() {
	// [1] Load database and scheduler settings, then open the PostgreSQL pool.
	// slog's JSON handler keeps process logs machine-readable for log collectors.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.NewServiceConfig("scheduler")
	if err != nil {
		logger.Error("load configuration", "error", err)
		os.Exit(1)
	}
	schedCfg, err := config.NewSchedulerConfig()
	if err != nil {
		logger.Error("load scheduler configuration", "error", err)
		os.Exit(1)
	}

	// [2] Watch for shutdown signals so polling and health serving can stop cleanly.
	// The same cancellation signal stops both polling and any in-flight database
	// work, then the HTTP health server gets a bounded graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := database.NewPostgres(ctx, cfg)
	if err != nil {
		logger.Error("connect database", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	// [3] Run the shared poller, which handles intervals, health checks, and shutdown.
	svc := scheduler.NewService(db)
	err = process.RunPoller(ctx, db, logger, process.PollerConfig{
		Name: "scheduler", Interval: schedCfg.Interval, BatchSize: schedCfg.BatchSize,
		ShutdownGrace: schedCfg.ShutdownGrace, HealthAddress: schedCfg.HealthAddress,
	}, func(ctx context.Context, batchSize int) (int, error) {
		// [4] Take one UTC timestamp for this batch and process jobs due by that time.
		// The batch deadline bounds the whole transaction and any lock wait.
		ctx, cancel := database.TxContext(ctx, cfg.DatabaseTxTimeout)
		defer cancel()
		return svc.ProcessDueJobs(ctx, batchSize, time.Now().UTC())
	}, func(count int, err error) {
		if err != nil && ctx.Err() == nil {
			logger.Error("scheduler poll failed", "error", err)
		}
		if count > 0 {
			logger.Info("scheduled occurrences created", "count", count)
		}
	})
	if err != nil {
		logger.Error("scheduler stopped", "error", err)
	}
}
