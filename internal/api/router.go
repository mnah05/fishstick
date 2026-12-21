package api

import (
	"context"
	"database/sql"
	"time"

	"github.com/fishstick/internal/database"
	"github.com/labstack/echo/v4"
)

const defaultTxTimeout = 15 * time.Second

// NewRouter registers job API routes under /v1 (production middleware: CORS, logging, etc.).
func NewRouter(db *sql.DB) *echo.Echo {
	return NewRouterWithTxTimeout(db, defaultTxTimeout)
}

// NewRouterWithTxTimeout is NewRouter with a per-request transaction deadline.
// A non-positive timeout disables the client-side deadline.
func NewRouterWithTxTimeout(db *sql.DB, txTimeout time.Duration) *echo.Echo {
	return newRouter(db, false, txTimeout)
}

// NewTestRouter is the same routes with minimal Echo middleware for tests.
func NewTestRouter(db *sql.DB) *echo.Echo {
	return newRouter(db, true, defaultTxTimeout)
}

func newRouter(db *sql.DB, testMode bool, txTimeout time.Duration) *echo.Echo {
	s := newServer(db)
	e := newEcho(testMode)
	e.Use(requestTimeout(txTimeout))

	v1 := e.Group("/v1")
	var healthCheck func(context.Context) (int32, error)
	if s.db != nil {
		healthCheck = s.queries.HealthCheck
	}
	v1.GET("/health/db", DatabaseHealth(healthCheck))

	v1.POST("/job/create", s.createJob)
	v1.GET("/list_runs", s.listRuns)
	v1.GET("/job/get/:job_id", s.getJob)
	v1.GET("/job/list", s.listJobs)
	v1.GET("/job/:job_id/runs", s.listJobRuns)
	v1.GET("/job/:job_id/run/:run_id", s.getJobRun)
	v1.POST("/cancel_run/:run_id", s.cancelRun)
	v1.POST("/job/update/:job_id", s.updateJob)
	v1.POST("/job/trigger/:job_id", s.triggerJob)
	v1.GET("/dlq", s.listDeadLetters)
	v1.GET("/dlq/:run_id", s.getDeadLetter)

	return e
}

// requestTimeout bounds the database work of each request, including waiting
// for a pooled connection, so a stalled query cannot outlive its transaction
// deadline.
func requestTimeout(timeout time.Duration) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			ctx, cancel := database.TxContext(c.Request().Context(), timeout)
			defer cancel()
			c.SetRequest(c.Request().WithContext(ctx))
			return next(c)
		}
	}
}
