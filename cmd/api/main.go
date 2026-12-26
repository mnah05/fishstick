// Command api wires configuration, PostgreSQL, and the HTTP router into one server.
//
// Flow:
//
//  1. config.NewServiceConfig("api") and config.NewAPIConfig() → DATABASE_*/API_* env + defaults
//  2. database.NewPostgres() → *sql.DB pool (pgx via database/sql), ping on startup
//  3. router.New(router.Deps{DB: db, TxTimeout: cfg.DatabaseTxTimeout})
//  4. newHTTPServer() → http.Server with timeouts and shutdown drain guard
//  5. ListenAndServe → graceful shutdown on SIGINT/SIGTERM, then db.Close()
//
// Shutdown:
//
//	On SIGINT/SIGTERM the server stops claiming new work (new requests receive
//	503 and the listener closes), then waits for in-flight handlers—and the
//	transactions they own—to finish for up to apiCfg.ShutdownGrace. The database
//	pool is closed only after the HTTP server has drained.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"github.com/fishstick/internal/config"
	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/fishstick/internal/router"
)

func main() {
	if err := run(); err != nil {
		slog.Error("API stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	// The signal context only wakes the supervisor below. Do not derive HTTP
	// request contexts from it: cancelling it on SIGTERM must not abort the
	// in-flight transaction we are deliberately draining.
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Load configuration.
	cfg, err := config.NewServiceConfig("api")
	if err != nil {
		return err
	}
	apiCfg, err := config.NewAPIConfig()
	if err != nil {
		return err
	}

	// 2. Connect to PostgreSQL.
	db, err := database.NewPostgres(signalCtx, cfg)
	if err != nil {
		return err
	}
	// Registered before the server so the pool outlives request draining.
	defer db.Close()

	// 3. Build the HTTP router.
	routes := router.New(router.Deps{
		DB:        db,
		TxTimeout: cfg.DatabaseTxTimeout,
	})

	// 4. Verify the database query path before opening the listener.
	queryCtx, cancelQuery := context.WithTimeout(signalCtx, cfg.DatabaseConnectTimeout)
	healthy, err := sqlc.New(db).HealthCheck(queryCtx)
	cancelQuery()
	if err != nil {
		return fmt.Errorf("startup database query: %w", err)
	}
	if healthy != 1 {
		return fmt.Errorf("startup database query returned %d, expected 1", healthy)
	}
	slog.Info("PostgreSQL connected; sqlc health query succeeded")

	// 5. Build and start the HTTP server.
	var draining atomic.Bool
	server := newHTTPServer(routes, apiCfg, &draining)

	serverErrors := make(chan error, 1)
	go func() {
		slog.Info("starting HTTP server", "address", server.Addr)
		serverErrors <- server.ListenAndServe()
	}()

	// 6. Wait for a server error or termination signal, then drain in-flight requests.
	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve HTTP: %w", err)
		}
		return nil
	case <-signalCtx.Done():
		// Restore default signal handling so a second SIGINT/SIGTERM exits
		// immediately instead of waiting out the drain deadline.
		stop()
		draining.Store(true)
		slog.Info("shutdown requested; refusing new work and draining in-flight requests",
			"grace_period", apiCfg.ShutdownGrace)
	}

	return shutdownHTTPServer(server, apiCfg)
}

func newHTTPServer(routes http.Handler, apiCfg *config.APIConfig, draining *atomic.Bool) *http.Server {
	return &http.Server{
		Addr: apiCfg.ListenAddress,
		// Reject work that arrives after shutdown has begun. Requests already
		// past this check are in flight and are allowed to finish below.
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if draining.Load() {
				w.Header().Set("Connection", "close")
				http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
				return
			}
			routes.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: apiCfg.ReadHeaderTimeout,
		ReadTimeout:       apiCfg.ReadTimeout,
		WriteTimeout:      apiCfg.WriteTimeout,
		IdleTimeout:       apiCfg.IdleTimeout,
	}
}

func shutdownHTTPServer(server *http.Server, apiCfg *config.APIConfig) error {
	// Shutdown closes the listener immediately, so no new work is claimed, and
	// then blocks until active handlers—and their transactions—have returned.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), apiCfg.ShutdownGrace)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		// The grace period expired. Force connections closed so a stuck client
		// cannot keep the process alive; closing them cancels request contexts
		// so handlers roll back any transaction still open.
		_ = server.Close()
		return fmt.Errorf("shutdown HTTP: %w", err)
	}

	slog.Info("in-flight requests drained; closing database pool")
	return nil
}
