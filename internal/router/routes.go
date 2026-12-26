package router

import (
	"github.com/fishstick/internal/handler"
	"github.com/labstack/echo/v4"
)

// registerRoutes maps every /v1 HTTP method and path to its handler method.
// Request flow: routes.go → handler/<feature>.go → service/<feature>.go → sqlc.
func registerRoutes(v1 *echo.Group, h *handler.Handler) {
	// Health — internal/handler/health.go
	v1.GET("/health/db", h.DatabaseHealth)

	// Jobs — internal/handler/job.go
	v1.POST("/job/create", h.CreateJob)
	v1.GET("/job/get/:job_id", h.GetJob)
	v1.GET("/job/list", h.ListJobs)
	v1.POST("/job/update/:job_id", h.UpdateJob)
	v1.POST("/job/trigger/:job_id", h.TriggerJob)

	// Runs — internal/handler/run.go
	v1.GET("/list_runs", h.ListRuns)
	v1.GET("/job/:job_id/runs", h.ListJobRuns)
	v1.GET("/job/:job_id/run/:run_id", h.GetJobRun)
	v1.POST("/cancel_run/:run_id", h.CancelRun)

	// DLQ — internal/handler/dlq.go
	v1.GET("/dlq", h.ListDeadLetters)
	v1.GET("/dlq/:run_id", h.GetDeadLetter)
}
