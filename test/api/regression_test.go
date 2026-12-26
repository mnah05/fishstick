package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fishstick/internal/router"
	"github.com/google/uuid"
)

func assertSingleValidationError(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	dec := json.NewDecoder(bytes.NewReader(rec.Body.Bytes()))
	if err := dec.Decode(&env); err != nil {
		t.Fatalf("decode error envelope: %v; body = %s", err, rec.Body.String())
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		t.Fatalf("expected single JSON object (EOF), got err=%v trailing=%v; body = %s", err, trailing, rec.Body.String())
	}
	if env.Error.Code != "VALIDATION_ERROR" {
		t.Fatalf("error.code = %q, want %q; body = %s", env.Error.Code, "VALIDATION_ERROR", rec.Body.String())
	}
}

func TestInvalidUUIDSingleJSONError(t *testing.T) {
	t.Parallel()
	r := router.NewTest(router.Deps{})
	validUUID := uuid.NewString()

	cases := []struct {
		name   string
		method string
		path   string
	}{
		{"get_job_bad_uuid", http.MethodGet, "/v1/job/get/bad"},
		{"get_run_bad_job_uuid", http.MethodGet, "/v1/job/bad/run/" + validUUID},
		{"get_run_bad_run_uuid", http.MethodGet, "/v1/job/" + validUUID + "/run/bad"},
		{"cancel_run_bad_uuid", http.MethodPost, "/v1/cancel_run/bad"},
		{"get_dlq_bad_uuid", http.MethodGet, "/v1/dlq/bad"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := jobRequest(r, tc.method, tc.path, "")
			assertSingleValidationError(t, rec)
		})
	}
}

func TestInvalidUTF8IdempotencyKey(t *testing.T) {
	t.Parallel()
	r := router.NewTest(router.Deps{})
	validJobBody := `{"name":"x","schedule_type":"MANUAL","event_type":"e"}`
	validJobID := uuid.NewString()

	routes := []struct {
		name string
		path string
		body string
	}{
		{"create_job", "/v1/job/create", validJobBody},
		{"trigger_job", "/v1/job/trigger/" + validJobID, ""},
	}
	keys := []struct {
		name string
		key  string
	}{
		{"short_latin1", string([]byte{0xe9, 0xe9, 0xe9})},
		{"long_latin1_1024", strings.Repeat("\xe9", 1024)},
	}

	for _, rt := range routes {
		for _, k := range keys {
			t.Run(rt.name+"_"+k.name, func(t *testing.T) {
				t.Parallel()
				req := httptest.NewRequest(http.MethodPost, rt.path, strings.NewReader(rt.body))
				if rt.body != "" {
					req.Header.Set("Content-Type", "application/json")
				}
				req.Header.Set("Idempotency-Key", k.key)
				rec := httptest.NewRecorder()
				r.ServeHTTP(rec, req)
				assertSingleValidationError(t, rec)
			})
		}
	}
}

func TestValidUTF8IdempotencyKeyLengthBounds(t *testing.T) {
	db := newIntegrationDB(t)
	r := router.NewTest(router.Deps{DB: db})
	jobID := insertTestJob(t, db)
	validJobBody := `{"name":"utf8-key-test","schedule_type":"MANUAL","event_type":"e"}`

	tooLong := strings.Repeat("é", 1025)  // 2050 UTF-8 bytes
	exactMax := strings.Repeat("é", 1024) // 2048 UTF-8 bytes

	for _, tc := range []struct {
		name string
		path string
		body string
	}{
		{"create_job", "/v1/job/create", validJobBody},
		{"trigger_job", "/v1/job/trigger/" + jobID.String(), ""},
	} {
		t.Run(tc.name+"_over_2048_bytes", func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			req.Header.Set("Idempotency-Key", tooLong)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			assertSingleValidationError(t, rec)
		})
	}

	t.Run("create_job_exact_2048_bytes", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/job/create", strings.NewReader(validJobBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", exactMax)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusCreated, rec.Body.String())
		}
	})

	t.Run("trigger_job_exact_2048_bytes", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/job/trigger/"+jobID.String(), nil)
		req.Header.Set("Idempotency-Key", exactMax)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusAccepted, rec.Body.String())
		}
	})
}
