package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fishstick/internal/config"
	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/instanceid"
	"github.com/fishstick/internal/messaging"
)

type Publisher interface {
	Publish(context.Context, []byte) error
}

func processBatch(ctx context.Context, db *sql.DB, publisher Publisher, workerID string, batchSize int, lockTTL, txTimeout time.Duration) (int, error) {
	// [1] Claim rows in one short SQL statement so parallel relays divide work safely.
	q := sqlc.New(db)
	claimCtx, cancelClaim := database.TxContext(ctx, txTimeout)
	rows, err := q.ClaimOutboxBatch(claimCtx, sqlc.ClaimOutboxBatchParams{LockedBy: sql.NullString{String: workerID, Valid: true}, LockSeconds: int32(lockTTL.Seconds()), BatchSize: int32(batchSize)})
	cancelClaim()
	if err != nil {
		return 0, fmt.Errorf("claim outbox batch: %w", err)
	}
	completed := 0
	var failures error
	for _, row := range rows {
		// [2] Broker confirmation comes before marking the outbox record published.
		if err := publisher.Publish(ctx, row.Message); err != nil {
			// [3] Failures return to PENDING with bounded backoff; expired locks are reclaimed by the next claim.
			releaseCtx, cancelRelease := database.TxContext(ctx, txTimeout)
			_, releaseErr := q.ReleaseOutboxClaim(releaseCtx, sqlc.ReleaseOutboxClaimParams{ID: row.ID, LockedBy: sql.NullString{String: workerID, Valid: true}, DelaySeconds: int32(backoff(row.PublishAttempts).Seconds()), LastError: sql.NullString{String: err.Error(), Valid: true}})
			cancelRelease()
			if releaseErr != nil {
				return completed, errors.Join(fmt.Errorf("publish event %s: %w", row.ID, err), fmt.Errorf("release claim: %w", releaseErr))
			}
			failures = errors.Join(failures, fmt.Errorf("publish event %s: %w", row.ID, err))
			continue
		}
		completeCtx, cancelComplete := database.TxContext(ctx, txTimeout)
		n, err := q.CompleteOutboxPublish(completeCtx, sqlc.CompleteOutboxPublishParams{ID: row.ID, LockedBy: sql.NullString{String: workerID, Valid: true}})
		cancelComplete()
		if err != nil {
			return completed, fmt.Errorf("complete publish %s: %w", row.ID, err)
		}
		if n != 1 {
			return completed, fmt.Errorf("publish claim %s was lost", row.ID)
		}
		completed++
	}
	return completed, failures
}

func backoff(attempts int32) time.Duration {
	d := time.Second << min(attempts, 9)
	if d > 5*time.Minute {
		return 5 * time.Minute
	}
	return d
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("relay startup failed", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	// [4] Load shared database settings and relay-specific transport settings.
	dbCfg, err := config.NewServiceConfig("relay")
	if err != nil {
		return fmt.Errorf("load database config: %w", err)
	}
	cfg, err := config.NewRelayConfig()
	if err != nil {
		return fmt.Errorf("load relay config: %w", err)
	}
	workerID := instanceid.New(cfg.WorkerID)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := database.NewPostgres(ctx, dbCfg)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer db.Close()
	return messaging.RunPublisher(ctx, logger, cfg, func(pub *messaging.Publisher) {
		count, err := processBatch(ctx, db, pub, workerID, cfg.BatchSize, cfg.LockTTL, dbCfg.DatabaseTxTimeout)
		if err != nil {
			logger.Error("relay poll failed", "error", err)
		}
		if count > 0 {
			logger.Info("outbox events published", "count", count)
		}
	})
}
