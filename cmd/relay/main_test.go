package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/fishstick/internal/messaging"
	"github.com/fishstick/internal/testsupport"
	"github.com/google/uuid"
)

type fakePublisher struct {
	err      error
	messages [][]byte
}

func (p *fakePublisher) Publish(_ context.Context, body []byte) error {
	if p.err != nil {
		return p.err
	}
	p.messages = append(p.messages, append([]byte(nil), body...))
	return nil
}

func FuzzBackoffIsBoundedAndMonotonic(f *testing.F) {
	for _, attempts := range []int32{0, 1, 8, 9, 10, 100, 1<<31 - 1} {
		f.Add(attempts)
	}
	f.Fuzz(func(t *testing.T, attempts int32) {
		if attempts < 0 {
			t.Skip()
		}

		got := backoff(attempts)
		if got < time.Second || got > 5*time.Minute {
			t.Fatalf("backoff(%d) = %s, want within [1s, 5m]", attempts, got)
		}
		if attempts < 9 && got != time.Second<<attempts {
			t.Fatalf("backoff(%d) = %s, want exponential delay", attempts, got)
		}
		if attempts >= 9 && got != 5*time.Minute {
			t.Fatalf("backoff(%d) = %s, want five-minute cap", attempts, got)
		}
		if attempts < 1<<31-1 {
			if next := backoff(attempts + 1); next < got {
				t.Fatalf("backoff decreased from %s at attempt %d to %s", got, attempts, next)
			}
		}
	})
}

func TestProcessBatchReleasesFailureAndPublishesAfterRetry(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "relay_test", nil)
	ctx := context.Background()
	jobID, runID, eventID := uuid.New(), uuid.New(), uuid.New()
	if _, err := db.Exec(`INSERT INTO jobs(id,name,event_type,payload,schedule_type,timezone) VALUES($1,'relay test','relay.event','{}','MANUAL','UTC')`, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO job_runs(id,job_id,scheduled_for,trigger_source,trigger_idempotency_key,trigger_request_hash,event_type_snapshot,payload_snapshot,status) VALUES($1,$2,NOW(),'MANUAL',$3,'hash','relay.event','{}','QUEUED')`, runID, jobID, runID.String()); err != nil {
		t.Fatal(err)
	}
	body, err := messaging.EncodeDispatch(runID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO outbox_events(id,run_id,event_kind,status,message) VALUES($1,$2,'JOB_DISPATCH','PENDING',$3)`, eventID, runID, body); err != nil {
		t.Fatal(err)
	}
	broken := &fakePublisher{err: errors.New("broker unavailable")}
	count, err := processBatch(ctx, db, broken, "relay-a", 10, time.Minute, 15*time.Second)
	if err == nil || count != 0 {
		t.Fatalf("failed publish = (%d,%v), want zero published and visible error", count, err)
	}
	var status string
	var attempts int
	var lastError sql.NullString
	if err = db.QueryRow(`SELECT status,publish_attempts,last_error FROM outbox_events WHERE id=$1`, eventID).Scan(&status, &attempts, &lastError); err != nil {
		t.Fatal(err)
	}
	if status != "PENDING" || attempts != 1 || !lastError.Valid {
		t.Fatalf("released outbox status=%s attempts=%d error=%v", status, attempts, lastError)
	}
	if _, err = db.Exec(`UPDATE outbox_events SET available_at=NOW() WHERE id=$1`, eventID); err != nil {
		t.Fatal(err)
	}
	working := &fakePublisher{}
	count, err = processBatch(ctx, db, working, "relay-a", 10, time.Minute, 15*time.Second)
	if err != nil || count != 1 {
		t.Fatalf("successful publish = (%d,%v)", count, err)
	}
	var wantMessage, gotMessage bytes.Buffer
	if len(working.messages) == 1 {
		if err := json.Compact(&wantMessage, body); err != nil {
			t.Fatal(err)
		}
		if err := json.Compact(&gotMessage, working.messages[0]); err != nil {
			t.Fatal(err)
		}
	}
	if len(working.messages) != 1 || !bytes.Equal(gotMessage.Bytes(), wantMessage.Bytes()) {
		t.Fatalf("published messages=%q", working.messages)
	}
	if err = db.QueryRow(`SELECT status FROM outbox_events WHERE id=$1`, eventID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "PUBLISHED" {
		t.Fatalf("status=%s, want PUBLISHED", status)
	}
}

func TestBatchPoolWaitDeadline(t *testing.T) {
	db := testsupport.IsolatedPostgresDB(t, "relay_deadline", nil)
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = processBatch(ctx, db, &fakePublisher{}, "relay", 10, time.Minute, 20*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("expected operation deadline, got %v (parent %v)", err, ctx.Err())
	}
}
