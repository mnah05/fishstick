package middleware

import (
	"time"

	"github.com/fishstick/internal/database"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

func Install(e *echo.Echo, testMode bool, timeout time.Duration) {
	e.Use(middleware.Recover())
	if !testMode {
		e.Use(middleware.CORS())
		e.Use(middleware.RequestLogger())
		e.Use(middleware.RequestID())
		e.Use(middleware.Secure())
		e.Use(middleware.BodyLimit("10M"))
	}
	e.Use(requestTimeout(timeout))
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
