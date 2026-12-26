// Package worker executes a claimed job while maintaining its lease.
package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/model/execution"
	"github.com/fishstick/internal/runstatus"
	"github.com/google/uuid"
)

type Handler func(context.Context, execution.Run) ([]byte, error)

type Settings struct {
	WorkerID      string
	Lease         time.Duration
	Heartbeat     time.Duration
	ShutdownGrace time.Duration
	TxTimeout     time.Duration
}

type Service struct {
	db       *sql.DB
	q        *sqlc.Queries
	logger   *slog.Logger
	settings Settings
	handlers map[string]Handler
}

func NewService(db *sql.DB, logger *slog.Logger, settings Settings, handlers map[string]Handler) *Service {
	return &Service{db: db, q: sqlc.New(db), logger: logger, settings: settings, handlers: handlers}
}

func owner(id string) sql.NullString { return sql.NullString{String: id, Valid: true} }

const (
	minPollBackoff  = 50 * time.Millisecond
	maxPollBackoff  = time.Second
	maxErrorBackoff = 10 * time.Second
)

// Run polls outbox_events for due JOB_DISPATCH rows until ctx is cancelled.
func (s *Service) Run(ctx context.Context) error {
	backoff := minPollBackoff
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		dispatch, err := s.claimDispatch(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			if !waitBackoff(ctx, backoff) {
				return ctx.Err()
			}
			backoff = nextBackoff(backoff, maxPollBackoff)
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.logger.Error("poll dispatch failed", "error", err)
			if !waitBackoff(ctx, backoff) {
				return ctx.Err()
			}
			backoff = nextBackoff(backoff, maxErrorBackoff)
			continue
		}
		backoff = minPollBackoff
		if err := s.HandleDispatch(ctx, dispatch.RunID); err != nil {
			if ctx.Err() == nil {
				s.logger.Error("handle dispatch failed", "run_id", dispatch.RunID, "error", err)
			}
			// Leave the row INFLIGHT so it is reclaimed after locked_until expires.
			continue
		}
		if err := s.deleteDispatch(ctx, dispatch.ID); err != nil && ctx.Err() == nil {
			s.logger.Error("delete dispatch failed", "dispatch_id", dispatch.ID, "run_id", dispatch.RunID, "error", err)
		}
	}
}

func (s *Service) claimDispatch(ctx context.Context) (database.Dispatch, error) {
	txCtx, cancel := database.TxContext(ctx, s.settings.TxTimeout)
	defer cancel()
	tx, _, err := database.BeginQueries(txCtx, s.db, nil)
	if err != nil {
		return database.Dispatch{}, err
	}
	defer tx.Rollback()
	dispatch, err := database.ReadDispatch(txCtx, tx, s.settings.WorkerID)
	if err != nil {
		return database.Dispatch{}, err
	}
	if err := tx.Commit(); err != nil {
		return database.Dispatch{}, err
	}
	return dispatch, nil
}

func (s *Service) deleteDispatch(ctx context.Context, dispatchID uuid.UUID) error {
	txCtx, cancel := database.TxContext(ctx, s.settings.TxTimeout)
	defer cancel()
	tx, _, err := database.BeginQueries(txCtx, s.db, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := database.DeleteDispatch(txCtx, tx, dispatchID); err != nil {
		return err
	}
	return tx.Commit()
}

func nextBackoff(current, limit time.Duration) time.Duration {
	next := current * 2
	if next > limit {
		next = limit
	}
	return next
}

func waitBackoff(ctx context.Context, base time.Duration) bool {
	// Add up to 25% jitter so multiple workers do not poll in lockstep.
	jitter := time.Duration(rand.Int64N(int64(base/4) + 1))
	timer := time.NewTimer(base + jitter)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// HandleDispatch returns nil when the delivery can be acknowledged, including
// when the referenced run no longer exists.
func (s *Service) HandleDispatch(ctx context.Context, runID uuid.UUID) error {
	lookupCtx, cancelLookup := database.TxContext(ctx, s.settings.TxTimeout)
	row, err := s.q.GetJobRunByID(lookupCtx, runID)
	run := execution.Run(row)
	cancelLookup()
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		s.logger.Error("read dispatched run", "run_id", runID, "error", err)
		return err
	}
	handler := s.handlers[run.EventTypeSnapshot]
	if handler == nil {
		handler = s.handlers["*"]
	}
	if err := s.processRun(ctx, runID, handler); err != nil {
		s.logger.Error("run processing failed", "run_id", runID, "error", err)
		return err
	}
	return nil
}

func (s *Service) processRun(ctx context.Context, runID uuid.UUID, handler Handler) error {
	// Redelivered messages wait for the current lease, then either reclaim
	// the run with a new fencing token or recover an expired terminal path.
	var run execution.Run
	for {
		claimed, err := s.claimRun(ctx, runID)
		if err == nil {
			run = claimed
			break
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("claim run: %w", err)
		}
		readCtx, cancelRead := database.TxContext(ctx, s.settings.TxTimeout)
		row, readErr := s.q.GetJobRunByID(readCtx, runID)
		current := execution.Run(row)
		cancelRead()
		if errors.Is(readErr, sql.ErrNoRows) {
			return nil
		}
		if readErr != nil {
			return fmt.Errorf("read unclaimed run: %w", readErr)
		}
		if current.Status == runstatus.CancelRequested && (!current.LeaseExpiresAt.Valid || !current.LeaseExpiresAt.Time.After(time.Now())) {
			return s.completeExpiredCancellation(ctx, runID)
		}
		if current.Status == runstatus.Running && (!current.LeaseExpiresAt.Valid || !current.LeaseExpiresAt.Time.After(time.Now())) {
			if err := s.failExpiredRun(ctx, runID); err != nil {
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
	return s.execute(ctx, run, handler)
}

func (s *Service) execute(ctx context.Context, run execution.Run, handler Handler) error {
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
	ticker := time.NewTicker(s.settings.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cancel()
			shutdownTimer := time.NewTimer(s.settings.ShutdownGrace)
			defer shutdownTimer.Stop()
			select {
			case result := <-resultCh:
				return s.finishRun(context.Background(), run, result.data, result.err)
			case <-shutdownTimer.C:
				return ctx.Err()
			}
		case <-ticker.C:
			// Renew only while this worker still owns the fencing token; observe cancellation on each tick.
			hbCtx, cancelHeartbeat := database.TxContext(ctx, s.settings.TxTimeout)
			n, err := s.q.HeartbeatRun(hbCtx, sqlc.HeartbeatRunParams{
				ID:             run.ID,
				WorkerID:       owner(s.settings.WorkerID),
				FencingToken:   run.FencingToken,
				LeaseExpiresAt: sql.NullTime{Time: time.Now().Add(s.settings.Lease).UTC(), Valid: true},
			})
			if err != nil {
				cancelHeartbeat()
				return fmt.Errorf("heartbeat run: %w", err)
			}
			if n == 0 {
				cancelHeartbeat()
				return errors.New("heartbeat rejected by fencing guard")
			}
			current, err := s.q.GetJobRunByID(hbCtx, run.ID)
			cancelHeartbeat()
			if err != nil {
				return fmt.Errorf("read run after heartbeat: %w", err)
			}
			if current.Status == runstatus.CancelRequested {
				cancel()
			}
		case result := <-resultCh:
			return s.finishRun(ctx, run, result.data, result.err)
		}
	}
}
