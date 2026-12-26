package api_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fishstick/internal/router"
	"github.com/google/uuid"
)

type checkResponse struct {
	http.ResponseWriter
	beforeWrite func()
}

func (w checkResponse) WriteHeader(code int) { w.beforeWrite(); w.ResponseWriter.WriteHeader(code) }

type failedLookup struct{ driver.Conn }

func (f failedLookup) Connect(context.Context) (driver.Conn, error)                 { return f, nil }
func (f failedLookup) Driver() driver.Driver                                        { return nil }
func (f failedLookup) Close() error                                                 { return nil }
func (f failedLookup) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) { return f, nil }
func (f failedLookup) Rollback() error                                              { return nil }
func (f failedLookup) Commit() error                                                { return errors.New("unexpected commit") }
func (f failedLookup) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, errors.New("lookup failed")
}

func TestCancelLookupErrorReleasesConnectionBeforeResponse(t *testing.T) {
	db := sql.OpenDB(failedLookup{})
	defer db.Close()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/cancel_run/"+uuid.NewString(), nil)
	router.NewTest(router.Deps{DB: db}).ServeHTTP(checkResponse{rec, func() {
		if db.Stats().InUse != 0 {
			t.Error("transaction open during response")
		}
	}}, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatal(rec.Code)
	}
}
