package handler

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/fishstick/internal/model/page"
	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
)

// Keep Echo's content-type dispatch while requiring exactly one JSON value.
type JSONSerializer struct{ echo.DefaultJSONSerializer }

func (JSONSerializer) Deserialize(c echo.Context, target any) error {
	return decodeBody(c.Request().Body, target, false)
}

func decodeBody(body io.Reader, target any, optional bool) error {
	if body == nil && optional {
		return nil
	}
	dec := json.NewDecoder(body)
	if err := dec.Decode(target); err != nil {
		if optional && errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return errors.New("unexpected trailing JSON")
	}
	return nil
}

func invalidBody(c echo.Context, err error) error {
	if errors.Is(err, echo.ErrStatusRequestEntityTooLarge) {
		return echo.ErrStatusRequestEntityTooLarge
	}
	return badRequest(c, errors.New("request body must be valid JSON"))
}

func pathUUID(c echo.Context, name string) (uuid.UUID, error) {
	id, err := uuid.Parse(c.Param(name))
	if err != nil {
		return uuid.Nil, fmt.Errorf("%s must be a UUID", name)
	}
	return id, nil
}

func optionalUUID(c echo.Context, name string) (*uuid.UUID, error) {
	raw := strings.TrimSpace(c.QueryParam(name))
	if raw == "" {
		return nil, nil
	}
	id, err := uuid.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%s must be a UUID", name)
	}
	return &id, nil
}

func parsePage(c echo.Context) (page.Page, error) {
	return page.Parse(c.QueryParam("limit"), c.QueryParam("cursor"))
}
