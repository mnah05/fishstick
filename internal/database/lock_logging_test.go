package database

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestLockErrorLogging(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	calls := 0
	handler := logLockErrors(logger, func(_ *pgconn.PgConn, e *pgconn.PgError) bool {
		calls++
		return e.Severity != "FATAL"
	})
	for _, tc := range []struct {
		code, severity string
		logged, keep   bool
	}{
		{"55P03", "ERROR", true, true},
		{"40P01", "ERROR", true, true},
		{"23505", "ERROR", false, true},
		{"57P01", "FATAL", false, false},
	} {
		logs.Reset()
		e := &pgconn.PgError{Code: tc.code, Severity: tc.severity, Message: "private", Detail: "private"}
		if handler(&pgconn.PgConn{}, e) != tc.keep {
			t.Errorf("changed connection decision for %s", tc.code)
		}
		if strings.Contains(logs.String(), "private") || (tc.logged && !strings.Contains(logs.String(), `"sqlstate":"`+tc.code+`"`)) || (!tc.logged && logs.Len() != 0) {
			t.Errorf("unexpected log for %s: %s", tc.code, logs.String())
		}
	}
	if calls != 4 {
		t.Errorf("handler called %d times, want 4", calls)
	}
}
