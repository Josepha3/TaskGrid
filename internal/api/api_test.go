package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// fakeStore only exercises error mapping; behaviour that depends on the
// database is covered by the integration tests against real PostgreSQL.
type fakeStore struct{ err error }

func (f fakeStore) Create(context.Context, jobs.NewJob, string) (jobs.Job, bool, error) {
	return jobs.Job{}, false, f.err
}
func (f fakeStore) Get(context.Context, string) (jobs.Job, error) { return jobs.Job{}, f.err }
func (f fakeStore) List(context.Context, jobs.ListFilter) ([]jobs.Job, *jobs.Cursor, error) {
	return nil, nil, f.err
}
func (f fakeStore) Cancel(context.Context, string) (jobs.Job, error) {
	return jobs.Job{Status: jobs.StatusRunning}, f.err
}
func (f fakeStore) Requeue(context.Context, string) (jobs.Job, error) {
	return jobs.Job{}, f.err
}
func (f fakeStore) RequeueDeadLetters(context.Context, string, int) (int64, error) { return 0, f.err }
func (f fakeStore) Failures(context.Context, string) ([]jobs.Failure, error)       { return nil, f.err }
func (f fakeStore) QueueDepth(context.Context, int) (int, error)                   { return 0, f.err }
func (f fakeStore) HasKey(context.Context, string) (bool, error)                   { return false, f.err }
func (f fakeStore) Workers(context.Context) ([]jobs.WorkerInfo, error)             { return nil, f.err }
func (f fakeStore) Stats(context.Context) (jobs.Stats, error)                      { return jobs.Stats{}, f.err }
func (f fakeStore) Ready(context.Context) error                                    { return f.err }

const id = "0b6f6a1e-9a0e-4c58-8a2e-0d0f3a1f2b3c"

func TestErrorResponses(t *testing.T) {
	valid := `{"type":"t","payload":{}}`
	secret := errors.New("password=hunter2")
	cases := []struct {
		name, method, path, body, contentType string
		storeErr                              error
		status                                int
		code                                  string
	}{
		{"unknown route", "GET", "/nope", "", "", nil, 404, "not_found"},
		{"wrong method", "DELETE", "/api/v1/jobs", "", "", nil, 405, "method_not_allowed"},
		{"wrong method on item", "PUT", "/api/v1/jobs/" + id, "", "", nil, 405, "method_not_allowed"},
		{"bad id", "GET", "/api/v1/jobs/abc", "", "", nil, 400, "invalid_job_id"},
		{"bad content type", "POST", "/api/v1/jobs", valid, "text/plain", nil, 415, "unsupported_media_type"},
		{"malformed", "POST", "/api/v1/jobs", "{", "application/json", nil, 400, "malformed_json"},
		{"oversized", "POST", "/api/v1/jobs", strings.Repeat(" ", 2000), "application/json", nil, 413, "payload_too_large"},
		{"validation", "POST", "/api/v1/jobs", "{}", "application/json", nil, 400, "validation_failed"},
		{"bad query", "GET", "/api/v1/jobs?limit=0", "", "", nil, 400, "validation_failed"},
		{"not found", "GET", "/api/v1/jobs/" + id, "", "", jobs.ErrNotFound, 404, "job_not_found"},
		{"conflict", "POST", "/api/v1/jobs", valid, "application/json", jobs.ErrIdempotencyConflict, 409, "idempotency_conflict"},
		{"not cancellable", "POST", "/api/v1/jobs/" + id + "/cancel", "", "", jobs.ErrNotCancellable, 409, "job_not_cancellable"},
		{"not retryable", "POST", "/api/v1/jobs/" + id + "/retry", "", "", jobs.ErrNotRetryable, 409, "job_not_retryable"},
		{"bad dead letter type", "POST", "/api/v1/dead-letters/retry?type=a%20b", "", "", nil, 400, "invalid_query"},
		{"db down", "POST", "/api/v1/jobs", valid, "application/json", fmt.Errorf("%w: %w", jobs.ErrUnavailable, secret), 503, "service_unavailable"},
		{"invalid data", "POST", "/api/v1/jobs", valid, "application/json", jobs.ErrInvalidData, 400, "invalid_data"},
		{"internal", "GET", "/api/v1/jobs", "", "", secret, 500, "internal_error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := New(Options{
				Store: fakeStore{tc.storeErr}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
				MaxBodyBytes: 1024, RequestTimeout: time.Second, ReadinessTimeout: time.Second,
			})
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", rec.Code, tc.status, rec.Body)
			}
			var body errorBody
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("not JSON: %s", rec.Body)
			}
			if body.Error.Code != tc.code || body.Error.Message == "" {
				t.Errorf("error %+v, want code %s", body.Error, tc.code)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("content type %q", ct)
			}
			if strings.Contains(rec.Body.String(), "hunter2") {
				t.Error("internal detail leaked to client")
			}
		})
	}
}

func TestPanicRecovery(t *testing.T) {
	s := &server{Options: Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), RequestTimeout: time.Second}}
	rec := httptest.NewRecorder()
	s.middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })).
		ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != 500 {
		t.Fatalf("status %d", rec.Code)
	}
}
