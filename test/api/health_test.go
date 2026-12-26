package api_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fishstick/internal/router"
)

type stubHealthConnector struct {
	query func(ctx context.Context) (driver.Rows, error)
}

func (c stubHealthConnector) Connect(context.Context) (driver.Conn, error) {
	return stubHealthConn{query: c.query}, nil
}
func (c stubHealthConnector) Driver() driver.Driver { return nil }

type stubHealthConn struct {
	driver.Conn
	query func(ctx context.Context) (driver.Rows, error)
}

func (c stubHealthConn) Close() error { return nil }
func (c stubHealthConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	return c.query(ctx)
}

type stubIntRows struct {
	val  int32
	done bool
}

func (r *stubIntRows) Columns() []string { return []string{"?column?"} }
func (r *stubIntRows) Close() error      { return nil }
func (r *stubIntRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(r.val)
	return nil
}

func TestDatabaseHealth(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		result int32
		err    error
		status int
	}{
		{name: "connected", result: 1, status: http.StatusOK},
		{name: "query error", err: errors.New("secret connection details"), status: http.StatusServiceUnavailable},
		{name: "unexpected result", result: 2, status: http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			called := false
			db := sql.OpenDB(stubHealthConnector{query: func(ctx context.Context) (driver.Rows, error) {
				called = true
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > 3*time.Second {
					t.Fatalf("expected a deadline within three seconds, got %v, %v", deadline, ok)
				}
				if test.err != nil {
					return nil, test.err
				}
				return &stubIntRows{val: test.result}, nil
			}})
			defer db.Close()
			response := httptest.NewRecorder()
			r := router.NewTest(router.Deps{DB: db})
			r.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/health/db", nil))
			if !called || response.Code != test.status {
				t.Fatalf("called=%v, status=%d, want %d", called, response.Code, test.status)
			}
			if response.Header().Get("Content-Type") != "application/json" {
				t.Fatal("response must be JSON")
			}
			if response.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("health response must not be cached")
			}
			var body map[string]any
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if test.status == http.StatusOK {
				if body["status"] != "ok" || body["database"] != "connected" {
					t.Fatalf("unexpected success body: %v", body)
				}
			} else {
				failure, ok := body["error"].(map[string]any)
				if !ok || failure["code"] != "DATABASE_UNAVAILABLE" {
					t.Fatalf("unexpected error body: %v", body)
				}
				if strings.Contains(response.Body.String(), "secret") {
					t.Fatal("response leaked internal error")
				}
			}
		})
	}
}

func TestDatabaseHealthUsesRequestContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db := sql.OpenDB(stubHealthConnector{query: func(ctx context.Context) (driver.Rows, error) {
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatalf("request cancellation was lost: %v", ctx.Err())
		}
		return nil, ctx.Err()
	}})
	defer db.Close()
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/health/db", nil).WithContext(ctx)
	r := router.NewTest(router.Deps{DB: db})
	r.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", response.Code)
	}
}
