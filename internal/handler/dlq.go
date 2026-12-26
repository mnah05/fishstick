package handler

import (
	"net/http"
	"strings"

	"github.com/fishstick/internal/model/dlq"
	"github.com/labstack/echo/v4"
)

func (h *Handler) GetDeadLetter(c echo.Context) error {
	id, err := pathUUID(c, "run_id")
	if err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.GetDeadLetter(c.Request().Context(), id)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}

func (h *Handler) ListDeadLetters(c echo.Context) error {
	limit, err := dlq.ParseLimit(strings.TrimSpace(c.QueryParam("limit")))
	if err != nil {
		return badRequest(c, err)
	}
	q := dlq.ListDeadLettersQuery{Limit: limit, ResolutionStatus: strings.TrimSpace(c.QueryParam("resolution_status"))}
	if err := q.Validate(); err != nil {
		return badRequest(c, err)
	}
	q.JobID, err = optionalUUID(c, "job_id")
	if err != nil {
		return badRequest(c, err)
	}
	q.RunID, err = optionalUUID(c, "run_id")
	if err != nil {
		return badRequest(c, err)
	}
	if raw := strings.TrimSpace(c.QueryParam("cursor")); raw != "" {
		at, id, err := dlq.ParseCursor(raw)
		if err != nil {
			return badRequest(c, err)
		}
		q.Cursor, q.CursorRunID = &at, &id
	}
	result, err := h.svc.ListDeadLetters(c.Request().Context(), q)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}
