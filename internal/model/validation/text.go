package validation

import (
	"bytes"
	"errors"
	"strings"
	"unicode/utf8"
)

func Text(values ...string) error {
	for _, s := range values {
		if !utf8.ValidString(s) {
			return errors.New("text must be valid UTF-8")
		}
		if strings.IndexByte(s, 0) >= 0 {
			return errors.New("text must not contain NUL characters")
		}
	}
	return nil
}

// JSON is already syntactically valid. Skip escaped backslashes so literal
// text like "\\u0000" still round-trips. This checks object keys too.
func Payload(raw []byte) error {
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
