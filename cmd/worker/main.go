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
	"github.com/fishstick/internal/runstatus"
	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"
)

type Handler func(context.Context, sqlc.JobRun) ([]byte, error)

// The development handler succeeds with an empty result. Deployments should
// register event-specific handlers for their own event types.
var handlers = map[string]Handler{"*": func(context.Context, sqlc.JobRun) ([]byte, error) { return []byte(`{}`), nil }}

func developmentHandler(delay time.Duration) Handler {
	return func(ctx context.Context, _ sqlc.JobRun) ([]byte, error) {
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

func settleDelivery(logger *slog.Logger, delivery amqp091.Delivery, acknowledge, requeue bool) {
	var err error
	if acknowledge {
		err = delivery.Ack(false)
	} else {
		err = delivery.Nack(false, requeue)
	}
	if err != nil {
		logger.Error("settle RabbitMQ delivery", "acknowledge", acknowledge, "requeue", requeue, "error", err)
	}
}

func claimRun(ctx context.Context, db *sql.DB, runID uuid.UUID, workerID string, lease, txTimeout time.Duration) (sqlc.JobRun, error) {
	ctx, cancel := database.TxContext(ctx, txTimeout)
	defer cancel()
	// [1] Lock the job before the run, matching API job-update serialization.
	// The SQL claim increments fencing_token so a reclaimed lease rejects old workers.
	tx, q, err := database.BeginQueries(ctx, db, nil)
	if err != nil {
		return sqlc.JobRun{}, err
	}
	defer tx.Rollback()
	run, err := database.LockJobRunForUpdate(ctx, q, runID)
	if err != nil {
		return sqlc.JobRun{}, err
	}
	claimed, err := q.ClaimRunToRunning(ctx, sqlc.ClaimRunToRunningParams{ID: runID, JobID: run.JobID, LeaseExpiresAt: sql.NullTime{Time: time.Now().Add(lease).UTC(), Valid: true}, WorkerID: sql.NullString{String: workerID, Valid: true}})
	if err != nil {
		return sqlc.JobRun{}, err
	}
	if err = tx.Commit(); err != nil {
		return sqlc.JobRun{}, err
	}
	return claimed, nil
}

func processRun(ctx context.Context, db *sql.DB, runID uuid.UUID, workerID string, lease, heartbeat, shutdownGrace, txTimeout time.Duration, handler Handler) error {
	queries := sqlc.New(db)
	// [2] Redelivered messages wait for the current lease, then either reclaim
	// the run with a new fencing token or recover an expired terminal path.
	var run sqlc.JobRun
	for {
		claimed, err := claimRun(ctx, db, runID, workerID, lease, txTimeout)
		if err == nil {
			run = claimed
			break
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("claim run: %w", err)
		}
		readCtx, cancelRead := database.TxContext(ctx, txTimeout)
		current, readErr := queries.GetJobRunByID(readCtx, runID)
		cancelRead()
		if errors.Is(readErr, sql.ErrNoRows) {
			return nil
		}
		if readErr != nil {
			return fmt.Errorf("read unclaimed run: %w", readErr)
		}
		if current.Status == runstatus.CancelRequested && (!current.LeaseExpiresAt.Valid || !current.LeaseExpiresAt.Time.After(time.Now())) {
			if err := completeExpiredCancellation(ctx, db, runID, txTimeout); err != nil {
				return err
			}
			return nil
		}
		if current.Status == runstatus.Running && (!current.LeaseExpiresAt.Valid || !current.LeaseExpiresAt.Time.After(time.Now())) {
			if err := failExpiredRun(ctx, db, runID, txTimeout); err != nil {
				return err
			}
			continue
		}
		waitUntil := time.Time{}
		if (current.Status == runstatus.Running || current.Status == runstatus.CancelRequested) && current.LeaseExpiresAt.Valid {
			waitUntil = current.LeaseExpiresAt.Time
		}
		if current.Status == runstatus.RetryWait && current.RetryAt.Valid {
			waitUntil = current.RetryAt.Time
		}
		if waitUntil.IsZero() {
			return nil
		}
		wait := time.Until(waitUntil)
		if wait <= 0 {
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	if handler == nil {
		return errors.New("no handler registered")
	}
	hctx, cancel := context.WithTimeout(ctx, time.Duration(run.TimeoutSeconds)*time.Second)
	defer cancel()
	type handlerResult struct {
		data []byte
		err  error
	}
	resultCh := make(chan handlerResult, 1)
	go func() { data, err := handler(hctx, run); resultCh <- handlerResult{data, err} }()
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cancel()
			shutdownTimer := time.NewTimer(shutdownGrace)
			defer shutdownTimer.Stop()
			select {
			case result := <-resultCh:
				return finishRun(context.Background(), db, run, workerID, result.data, result.err, txTimeout)
			case <-shutdownTimer.C:
				return ctx.Err()
			}
		case <-ticker.C:
			// [3] Renew only while this worker still owns the fencing token; observe cancellation on each tick.
			hbCtx, cancelHeartbeat := database.TxContext(ctx, txTimeout)
			n, err := queries.HeartbeatRun(hbCtx, sqlc.HeartbeatRunParams{ID: run.ID, WorkerID: sql.NullString{String: workerID, Valid: true}, FencingToken: run.FencingToken, LeaseExpiresAt: sql.NullTime{Time: time.Now().Add(lease).UTC(), Valid: true}})
			if err != nil {
				cancelHeartbeat()
				return fmt.Errorf("heartbeat run: %w", err)
			}
			if n == 0 {
				cancelHeartbeat()
				return errors.New("heartbeat rejected by fencing guard")
			}
			current, err := queries.GetJobRunByID(hbCtx, run.ID)
			cancelHeartbeat()
			if err != nil {
				return fmt.Errorf("read run after heartbeat: %w", err)
			}
			if current.Status == runstatus.CancelRequested {
				cancel()
			}
		case result := <-resultCh:
			return finishRun(ctx, db, run, workerID, result.data, result.err, txTimeout)
		}
	}
}

func finishRun(ctx context.Context, db *sql.DB, run sqlc.JobRun, workerID string, result []byte, handlerErr error, txTimeout time.Duration) error {
	// [4] Read and write terminal state in one transaction, locking the job
	// before the run like claims and API updates. Conditional terminal writes
	// prevent stale handlers from winning completion races.
	ctx, cancel := database.TxContext(ctx, txTimeout)
	defer cancel()
	tx, q, err := database.BeginQueries(ctx, db, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := database.LockJobRunForUpdate(ctx, q, run.ID)
	if err != nil {
		return err
	}
	owner := sql.NullString{String: workerID, Valid: true}
	if current.Status == runstatus.CancelRequested {
		n, err := q.CompleteRunCancelled(ctx, sqlc.CompleteRunCancelledParams{ID: run.ID, WorkerID: owner, FencingToken: run.FencingToken})
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("cancel completion rejected by fencing guard")
		}
		return tx.Commit()
	}
	if handlerErr == nil {
		n, err := q.CompleteRunSucceeded(ctx, sqlc.CompleteRunSucceededParams{ID: run.ID, WorkerID: owner, FencingToken: run.FencingToken, Result: sql.Null[[]byte]{V: result, Valid: len(result) > 0}})
		if err != nil {
			return err
		}
		if n == 0 {
			n, err = q.CompleteRunCancelled(ctx, sqlc.CompleteRunCancelledParams{ID: run.ID, WorkerID: owner, FencingToken: run.FencingToken})
			if err != nil {
				return err
			}
			if n == 0 {
				return errors.New("success completion rejected by fencing guard")
			}
		}
		return tx.Commit()
	}
	// [5] Retry scheduling or permanent failure plus its DLQ row commit together.
	message := sql.NullString{String: handlerErr.Error(), Valid: true}
	n, err := q.ScheduleRunRetry(ctx, sqlc.ScheduleRunRetryParams{ID: run.ID, WorkerID: owner, FencingToken: run.FencingToken, LastError: message})
	if err != nil {
		return err
	}
	if n == 0 {
		n, err = q.FailRunPermanent(ctx, sqlc.FailRunPermanentParams{ID: run.ID, WorkerID: owner, FencingToken: run.FencingToken, LastError: message})
		if err != nil {
			return err
		}
		if n == 0 {
			n, err = q.CompleteRunCancelled(ctx, sqlc.CompleteRunCancelledParams{ID: run.ID, WorkerID: owner, FencingToken: run.FencingToken})
			if err != nil {
				return err
			}
			if n == 0 {
				return errors.New("failure completion rejected by fencing guard")
			}
		} else if err = q.InsertDeadLetter(ctx, run.ID); err != nil {
			return err
		}
	} else {
		retryEventID, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("generate retry outbox id: %w", err)
		}
		dispatchBody, err := messaging.EncodeDispatch(run.ID)
		if err != nil {
			return fmt.Errorf("encode retry dispatch: %w", err)
		}
		if err = q.InsertRetryDispatch(ctx, sqlc.InsertRetryDispatchParams{ID: retryEventID, RunID: run.ID, Message: dispatchBody}); err != nil {
			return fmt.Errorf("enqueue retry dispatch: %w", err)
		}
	}
	return tx.Commit()
}

func failExpiredRun(ctx context.Context, db *sql.DB, runID uuid.UUID, txTimeout time.Duration) error {
	ctx, cancel := database.TxContext(ctx, txTimeout)
	defer cancel()
	// [6] A crashed worker on its final try has no handler left to report failure.
	// The lease guard and DLQ insert run in one transaction when its message returns.
	tx, q, err := database.BeginQueries(ctx, db, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	n, err := q.FailExpiredRun(ctx, runID)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	if err = q.InsertDeadLetter(ctx, runID); err != nil {
		return err
	}
	return tx.Commit()
}

func completeExpiredCancellation(ctx context.Context, db *sql.DB, runID uuid.UUID, txTimeout time.Duration) error {
	ctx, cancel := database.TxContext(ctx, txTimeout)
	defer cancel()
	tx, q, err := database.BeginQueries(ctx, db, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	n, err := q.CompleteExpiredRunCancelled(ctx, runID)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	return tx.Commit()
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("worker startup failed", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	// [7] Connect to Postgres and RabbitMQ before accepting dispatches.
	dbCfg, err := config.NewServiceConfig("worker")
	if err != nil {
		return fmt.Errorf("load database config: %w", err)
	}
	cfg, err := config.NewWorkerConfig()
	if err != nil {
		return fmt.Errorf("load worker config: %w", err)
	}
	workerID := instanceid.New(cfg.WorkerID)
	handlers["*"] = developmentHandler(cfg.StubDelay)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := database.NewPostgres(ctx, dbCfg)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer db.Close()
	conn, err := amqp091.Dial(cfg.RabbitURL)
	if err != nil {
		return fmt.Errorf("connect RabbitMQ: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open RabbitMQ channel: %w", err)
	}
	defer ch.Close()
	queue, err := messaging.DeclareDispatchQueue(ch, cfg.Exchange, cfg.Queue, cfg.RoutingKey)
	if err != nil {
		return fmt.Errorf("declare dispatch queue: %w", err)
	}
	if err = ch.Qos(cfg.Prefetch, 0, false); err != nil {
		return fmt.Errorf("set consumer prefetch: %w", err)
	}
	deliveries, err := ch.Consume(queue.Name, workerID, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("start consumer: %w", err)
	}
	logger.Info("worker started", "queue", queue.Name, "worker_id", workerID)
	queries := sqlc.New(db)
	// [8] Ack only after the database transition succeeds; requeue transient failures.
	for {
		select {
		case <-ctx.Done():
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				logger.Error("RabbitMQ consumer stopped")
				return nil
			}
			runID, err := messaging.DecodeDispatch(delivery.Body)
			if err != nil {
				logger.Error("decode dispatch message", "error", err)
				settleDelivery(logger, delivery, false, false)
				continue
			}
			lookupCtx, cancelLookup := database.TxContext(ctx, dbCfg.DatabaseTxTimeout)
			run, err := queries.GetJobRunByID(lookupCtx, runID)
			cancelLookup()
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					settleDelivery(logger, delivery, true, false)
				} else {
					logger.Error("read dispatched run", "run_id", runID, "error", err)
					settleDelivery(logger, delivery, false, true)
				}
				continue
			}
			handler := handlers[run.EventTypeSnapshot]
			if handler == nil {
				handler = handlers["*"]
			}
			if err := processRun(ctx, db, runID, workerID, cfg.LeaseDuration, cfg.HeartbeatInterval, cfg.ShutdownGrace, dbCfg.DatabaseTxTimeout, handler); err != nil {
				logger.Error("run processing failed", "run_id", runID, "error", err)
				settleDelivery(logger, delivery, false, true)
			} else {
				settleDelivery(logger, delivery, true, false)
			}
		}
	}
}
