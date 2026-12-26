package handler

import (
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/fishstick/internal/model/job"
	"github.com/fishstick/internal/model/validation"
	"github.com/labstack/echo/v4"
)

func idempotencyKey(c echo.Context) string {
	return strings.TrimSpace(c.Request().Header.Get("Idempotency-Key"))
}

func (h *Handler) CreateJob(c echo.Context) error {
	var p job.CreateJobPayload
	if err := c.Bind(&p); err != nil {
		return invalidBody(c, err)
	}
	if err := p.Validate(); err != nil {
		return badRequest(c, err)
	}
	key := idempotencyKey(c)
	if err := validation.Text(key); err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.CreateJob(c.Request().Context(), p, key)
	if err != nil {
		return writeFailure(c, err)
	}
	status := http.StatusCreated
	if result.Replayed {
		status = http.StatusOK
	}
	return c.JSON(status, result.Job)
}

func (h *Handler) UpdateJob(c echo.Context) error {
	id, err := pathUUID(c, "job_id")
	if err != nil {
		return badRequest(c, err)
	}
	var p job.UpdateJobPayload
	if err := c.Bind(&p); err != nil {
		return invalidBody(c, err)
	}
	if err := p.Validate(); err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.UpdateJob(c.Request().Context(), id, p)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}

func (h *Handler) TriggerJob(c echo.Context) error {
	id, err := pathUUID(c, "job_id")
	if err != nil {
		return badRequest(c, err)
	}
	key := idempotencyKey(c)
	if key == "" {
		return badRequest(c, errors.New("Idempotency-Key header is required"))
	}
	if err := validation.Text(key); err != nil {
		return badRequest(c, err)
	}
	if body := c.Request().Body; body != nil {
		var b [1]byte
		n, err := io.ReadFull(body, b[:])
		if n != 0 || err != nil && !errors.Is(err, io.EOF) {
			return badRequest(c, errors.New("request body must be empty"))
		}
	}
	result, err := h.svc.TriggerJob(c.Request().Context(), id, key)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusAccepted, result)
}

func (h *Handler) GetJob(c echo.Context) error {
	id, err := pathUUID(c, "job_id")
	if err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.GetJob(c.Request().Context(), id)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}

func (h *Handler) ListJobs(c echo.Context) error {
	p, err := parsePage(c)
	if err != nil {
		return badRequest(c, err)
	}
	q := job.ListJobsQuery{Page: p, ScheduleType: c.QueryParam("schedule_type"), EventType: c.QueryParam("event_type")}
	if err := q.Validate(); err != nil {
		return badRequest(c, err)
	}
	result, err := h.svc.ListJobs(c.Request().Context(), q)
	if err != nil {
		return writeFailure(c, err)
	}
	return c.JSON(http.StatusOK, result)
}
