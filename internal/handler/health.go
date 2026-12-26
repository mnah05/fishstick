package handler

import (
	"net/http"

	"github.com/labstack/echo/v4"
)

func (h *Handler) DatabaseHealth(c echo.Context) error {
	c.Response().Header().Set("Cache-Control", "no-store")
	if err := h.svc.DatabaseHealth(c.Request().Context()); err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, map[string]string{"status": "ok", "database": "connected"})
}
