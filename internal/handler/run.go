package handler

import (
	"net/http"
	"strings"

	"github.com/fishstick/internal/model/run"
	"github.com/labstack/echo/v4"
)

func (h *Handler) CancelRun(c echo.Context) error {
	id, err := pathUUID(c, "run_id")
	if err != nil {
		return badRequest(c, err)
	}
	var p run.CancelRunPayload
	if err := decodeBody(c.Request().Body, &p, true); err != nil {
		return invalidBody(c, err)
	}
	if err := p.Validate(); err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.CancelRun(c.Request().Context(), id, p)
	if err != nil {
		return writeFailure(c, err)
	}
	status := http.StatusOK
	if result.Cooperative {
		status = http.StatusAccepted
	}
	return c.JSON(status, result.Run)
}

func (h *Handler) GetJobRun(c echo.Context) error {
	jobID, err := pathUUID(c, "job_id")
	if err != nil {
		return badRequest(c, err)
	}
	runID, err := pathUUID(c, "run_id")
	if err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.GetJobRun(c.Request().Context(), jobID, runID)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}

func (h *Handler) ListJobRuns(c echo.Context) error {
	id, err := pathUUID(c, "job_id")
	if err != nil {
		return badRequest(c, err)
	}
	p, err := parsePage(c)
	if err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.ListJobRuns(c.Request().Context(), id, p)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}

func (h *Handler) ListRuns(c echo.Context) error {
	p, err := parsePage(c)
	if err != nil {
		return badRequest(c, err)
	}
	id, err := optionalUUID(c, "job_id")
	if err != nil {
		return badRequest(c, err)
	}
	q := run.ListRunsQuery{Page: p, JobID: id,
		Status:        strings.TrimSpace(c.QueryParam("status")),
		TriggerSource: strings.TrimSpace(c.QueryParam("trigger_source")),
		EventType:     strings.TrimSpace(c.QueryParam("event_type"))}
	if err := q.Validate(); err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.ListRuns(c.Request().Context(), q)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}
