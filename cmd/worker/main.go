package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fishstick/internal/config"
	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/instanceid"
	"github.com/fishstick/internal/model/execution"
	"github.com/fishstick/internal/service/worker"
)

func developmentHandler(delay time.Duration) worker.Handler {
	return func(ctx context.Context, _ execution.Run) ([]byte, error) {
		if delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		return []byte(`{}`), nil
	}
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("worker startup failed", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	dbCfg, err := config.NewServiceConfig("worker")
	if err != nil {
		return fmt.Errorf("load database config: %w", err)
	}
	cfg, err := config.NewWorkerConfig()
	if err != nil {
		return fmt.Errorf("load worker config: %w", err)
	}
	workerID := instanceid.New(cfg.WorkerID)
	handlers := map[string]worker.Handler{"*": developmentHandler(cfg.StubDelay)}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := database.OpenPostgres(dbCfg)
	if err != nil {
		return fmt.Errorf("configure database: %w", err)
	}
	defer db.Close()

	svc := worker.NewService(db, logger, worker.Settings{
		WorkerID: workerID, Lease: cfg.LeaseDuration, Heartbeat: cfg.HeartbeatInterval,
		ShutdownGrace: cfg.ShutdownGrace, TxTimeout: dbCfg.DatabaseTxTimeout,
	}, handlers)
	svc.Run(ctx)
	return nil
}
