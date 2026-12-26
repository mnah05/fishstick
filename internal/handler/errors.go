package handler

import (
	"errors"
	"net/http"

	"github.com/fishstick/internal/model/validation"
	"github.com/fishstick/internal/service"
	"github.com/labstack/echo/v4"
)

func writeAPIError(c echo.Context, status int, code, message string, details any) error {
	failure := map[string]any{"code": code, "message": message}
	if details != nil {
		failure["details"] = details
	}
	return c.JSON(status, map[string]any{"error": failure})
}

func badRequest(c echo.Context, err error) error {
	var fields validation.ValidationErrors
	if errors.As(err, &fields) {
		return writeAPIError(c, http.StatusBadRequest, "VALIDATION_ERROR", "invalid request fields", map[string]any{"fields": fields})
	}
	return writeAPIError(c, http.StatusBadRequest, "VALIDATION_ERROR", err.Error(), nil)
}

func writeFailure(c echo.Context, err error) error {
	var failure *service.Failure
	if !errors.As(err, &failure) {
		return writeAPIError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error", nil)
	}
	status := http.StatusInternalServerError
	switch failure.Code {
	case "NOT_FOUND":
		status = http.StatusNotFound
	case "VALIDATION_ERROR":
		status = http.StatusBadRequest
	case "IDEMPOTENCY_KEY_REUSED", "JOB_BUSY", "RUN_ALREADY_TERMINAL", "RUN_NOT_CANCELLABLE":
		status = http.StatusConflict
	case "DATABASE_UNAVAILABLE":
		status = http.StatusServiceUnavailable
	}
	return writeAPIError(c, status, failure.Code, failure.Message, failure.Details)
}
