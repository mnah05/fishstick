package api_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fishstick/internal/router"
	"github.com/google/uuid"
)

func TestRejectedJobInputs(t *testing.T) {
	db := newIntegrationDB(t)
	router := router.NewTest(router.Deps{DB: db})
	valid := `{"name":"x","schedule_type":"MANUAL","event_type":"e"}`
	for _, body := range []string{
		valid + "{}",
		strings.Replace(valid, "x", `x\u0000`, 1),
		strings.Replace(valid, `"e"`, `"`+strings.Repeat("é", 1025)+`"`, 1),
		`{"name":"x","schedule_type":"MANUAL","event_type":"e","cron_expression":" "}`,
		`{"name":"x","schedule_type":"MANUAL","event_type":"e","payload":{"nested":["\u0000"]}}`,
		`{"name":"x","schedule_type":"CRON","event_type":"e","cron_expression":"@every 0s"}`,
		`{"name":"x","schedule_type":"CRON","event_type":"e","cron_expression":"@every -1s"}`,
	} {
		if rec := jobRequest(router, "POST", "/v1/job/create", body); rec.Code != 400 {
			t.Errorf("got %d for %.80s", rec.Code, body)
		}
	}
	for path, body := range map[string]string{"/v1/job/create": valid, "/v1/job/trigger/" + uuid.NewString(): ""} {
		req := httptest.NewRequest("POST", path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", strings.Repeat("a", 2049))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != 400 {
			t.Errorf("%s returned %d", path, rec.Code)
		}
	}
}

func TestExhaustedOnceAndRetryCancellation(t *testing.T) {
	db := newIntegrationDB(t)
	router := router.NewTest(router.Deps{DB: db})
	id := uuid.New()
	if _, err := db.Exec(`INSERT INTO jobs (id,name,event_type,payload,timeout_seconds,max_attempts,schedule_type,scheduled_at) VALUES ($1,'before','e','{}',45,5,'ONCE',now()-interval '1 day')`, id); err != nil {
		t.Fatal(err)
	}
	update := "/v1/job/update/" + id.String()
	if rec := jobRequest(router, "POST", update, `{"name":"after"}{}`); rec.Code != 400 {
		t.Fatal(rec.Code)
	}
	if rec := jobRequest(router, "POST", update, `{"name":"after"}`); rec.Code != 200 {
		t.Fatal(rec.Body.String())
	}
	var ok bool
	if err := db.QueryRow(`SELECT name='after' AND next_run_at IS NULL AND scheduled_at<now() FROM jobs WHERE id=$1`, id).Scan(&ok); err != nil || !ok {
		t.Fatalf("metadata edit: ok=%v err=%v", ok, err)
	}
	run := insertTestRun(t, db, id, "RETRY_WAIT")
	if _, err := db.Exec(`UPDATE job_runs SET retry_at=now()+interval '1 minute' WHERE id=$1`, run); err != nil {
		t.Fatal(err)
	}
	cancel := "/v1/cancel_run/" + run.String()
	for _, body := range []string{`{}{}`, `{"reason":"\u0000"}`} {
		if rec := jobRequest(router, "POST", cancel, body); rec.Code != 400 {
			t.Fatal(rec.Code)
		}
	}
	if rec := jobRequest(router, "POST", cancel, ""); rec.Code != 200 {
		t.Fatal(rec.Body.String())
	}
	if err := db.QueryRow(`SELECT status='CANCELLED' AND finished_at IS NOT NULL AND finished_at=cancelled_at AND retry_at IS NULL FROM job_runs WHERE id=$1`, run).Scan(&ok); err != nil || !ok {
		t.Fatalf("cancellation: ok=%v err=%v", ok, err)
	}
}
