//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
)

func TestStatsAndMetrics(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	e := newEnv(t, dbURL, "")

	r := e.do("GET", "/api/v1/stats", "", nil) // empty database
	e.expect(r, 200)

	ok := add(t, s, `{"type":"sleep","payload":{"duration_ms":20}}`).ID
	bad := add(t, s, `{"type":"fail","payload":{}}`).ID
	add(t, s, `{"type":"echo","payload":{},"scheduled_at":"2100-01-01T00:00:00Z"}`)
	startEngine(t, s, handlers.Builtin(time.Second), "w", 2)
	await(t, s, ok, jobs.StatusSucceeded)
	await(t, s, bad, jobs.StatusFailed)
	e.create(submission)                // a type without a handler, so it fails
	time.Sleep(2100 * time.Millisecond) // the statistics cache

	r = e.do("GET", "/api/v1/stats", "", nil)
	e.expect(r, 200)
	var st jobs.Stats
	if err := json.Unmarshal(r.body, &st); err != nil {
		t.Fatal(err)
	}
	var succeeded, failed int
	for _, b := range st.Throughput {
		succeeded += b.Succeeded
		failed += b.Failed
	}
	if len(st.Throughput) != 30 || succeeded < 1 || failed != 2 || st.Counts[jobs.StatusFailed] != 2 {
		t.Fatalf("%s", r.body)
	}
	if st.ExecutionMS.P99 < 15 || st.ExecutionMS.P50 > st.ExecutionMS.P99 {
		t.Errorf("latency: %+v", st.ExecutionMS)
	}

	// A job cancelled while waiting to retry did not execute for that long.
	e.sql(`INSERT INTO jobs (type, payload, status, attempt_count, started_at, completed_at, last_error)
		VALUES ('echo', '{}', 'cancelled', 1, now() - interval '10 minutes', now(), 'x')`)
	after, err := s.Stats(context.Background())
	if err != nil || after.ExecutionMS.P99 > 60_000 {
		t.Errorf("cancelled job counted as execution: %+v %v", after.ExecutionMS, err)
	}

	r = e.do("GET", "/metrics", "", nil)
	e.expect(r, 200)
	for _, want := range []string{
		`taskgrid_database_up 1`, `taskgrid_jobs{status="failed"} 2`,
		`taskgrid_http_requests_total{route="POST /api/v1/jobs",code="201"} 1`,
		`taskgrid_jobs_submitted_total 1`,
	} {
		if !strings.Contains(string(r.body), want) {
			t.Errorf("missing %q in\n%s", want, r.body)
		}
	}
}
