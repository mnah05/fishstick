package api

import (
	"bytes"
	"errors"
	"strings"
)

func validateText(values ...string) error {
	for _, s := range values {
		if strings.IndexByte(s, 0) >= 0 {
			return errors.New("text must not contain NUL characters")
		}
	}
	return nil
}

// JSON is already syntactically valid. Skip escaped backslashes so literal
// text like "\\u0000" still round-trips. This checks object keys too.
func validatePayload(raw []byte) error {
	for {
		at := bytes.IndexByte(raw, '\\')
		if at < 0 {
			return nil
		}
		raw = raw[at+1:]
		if bytes.HasPrefix(raw, []byte("u0000")) {
			return errors.New("payload must not contain NUL characters")
		}
		if len(raw) > 0 {
			raw = raw[1:]
		}
	}
}

// Reserve space for UUIDs and tuple overhead in composite indexes.
const maxIndexedBytes = 2048

func validateJobInput(payload []byte, fields ...*string) error {
	for _, field := range fields {
		if field != nil {
			if err := validateText(*field); err != nil {
				return err
			}
		}
	}
	return validatePayload(payload)
}
