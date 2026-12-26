package router

import (
	"database/sql"
	"time"

	"github.com/fishstick/internal/handler"
	"github.com/fishstick/internal/middleware"
	"github.com/fishstick/internal/service"
	"github.com/labstack/echo/v4"
)

const defaultTestTxTimeout = 15 * time.Second

// Deps holds the process-level dependencies wired into the HTTP router.
// Future shared essentials (for example, a Redis client) can be added here.
type Deps struct {
	DB        *sql.DB
	TxTimeout time.Duration
}

// New creates an Echo router with production middleware and registers /v1 routes.
// A non-positive TxTimeout disables the per-request transaction deadline.
func New(deps Deps) *echo.Echo {
	return newRouter(deps, false)
}

// NewTest creates an Echo router with minimal middleware for tests and registers /v1 routes.
func NewTest(deps Deps) *echo.Echo {
	if deps.TxTimeout <= 0 {
		deps.TxTimeout = defaultTestTxTimeout
	}
	return newRouter(deps, true)
}

func newRouter(deps Deps, testMode bool) *echo.Echo {
	services := service.New(deps.DB)
	handlers := handler.New(services)

	e := echo.New()
	e.HideBanner = true
	e.JSONSerializer = handler.JSONSerializer{}
	middleware.Install(e, testMode, deps.TxTimeout)
	registerRoutes(e.Group("/v1"), handlers)
	return e
}
