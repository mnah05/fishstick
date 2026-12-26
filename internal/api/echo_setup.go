package api

import (
	"encoding/json"
	"errors"
	"io"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

type echoValidator struct{}

func (echoValidator) Validate(i any) error {
	return Validate(i)
}

// newEcho installs the shared base middleware; test mode stops at recovery.
func newEcho(testMode bool) *echo.Echo {
	e := echo.New()
	e.HideBanner = true
	e.JSONSerializer = strictSerializer{}
	e.Validator = echoValidator{}
	e.Use(middleware.Recover())
	if testMode {
		return e
	}
	e.Use(middleware.CORS())
	e.Use(middleware.RequestLogger())
	e.Use(middleware.RequestID())
	e.Use(middleware.Secure())
	e.Use(middleware.BodyLimit("10M"))
	return e
}

// Keep Echo's content-type dispatch while requiring exactly one JSON value.
type strictSerializer struct{ echo.DefaultJSONSerializer }

func (strictSerializer) Deserialize(c echo.Context, target any) error {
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
