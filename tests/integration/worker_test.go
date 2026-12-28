//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
	"github.com/Josepha3/TaskGrid/internal/storage"
	"github.com/Josepha3/TaskGrid/internal/worker"
	"github.com/Josepha3/TaskGrid/migrations"
)

func openStore(t *testing.T, dbURL string) *storage.Store {
	t.Helper()
	s, err := storage.Open(context.Background(), dbURL, storage.Options{
		MaxConns: 10, ConnectTimeout: time.Second, StatementTimeout: 5 * time.Second,
	}, migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func startEngine(t *testing.T, s *storage.Store, r *handlers.Registry, id string, concurrency int) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	e := worker.New(s, r, slog.New(slog.NewTextHandler(io.Discard, nil)), worker.Options{
		ID: id, Concurrency: concurrency, PollInterval: 20 * time.Millisecond, JobTimeout: 500 * time.Millisecond,
		ShutdownGrace: 5 * time.Second, FinalizeTimeout: 2 * time.Second, DBTimeout: 3 * time.Second,
		MaxBackoff: 100 * time.Millisecond,
	})
	go func() { done <- e.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func add(t *testing.T, s *storage.Store, body string) jobs.Job {
	t.Helper()
	n, err := jobs.ParseNewJob([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	j, _, err := s.Create(context.Background(), n, "")
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func get(t *testing.T, s *storage.Store, id string) jobs.Job {
	t.Helper()
	j, err := s.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func await(t *testing.T, s *storage.Store, id string, want jobs.Status) jobs.Job {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		j := get(t, s, id)
		if j.Status == want {
			return j
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s is %s, want %s", id, j.Status, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func claim(t *testing.T, s *storage.Store, id string) *jobs.Claim {
	t.Helper()
	c, err := s.Claim(context.Background(), id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestExecutionLifecycle(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	cases := []struct {
		body, result, errText string
		status                jobs.Status
	}{
		{`{"type":"echo","payload":{"n":12345678901234567890}}`, `{"n": 12345678901234567890}`, "", jobs.StatusSucceeded},
		{`{"type":"sleep","payload":{"duration_ms":10}}`, `{"slept_ms": 10}`, "", jobs.StatusSucceeded},
		{`{"type":"compute","payload":{"data":"abc"}}`, `{"sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "iterations": 1}`, "", jobs.StatusSucceeded},
		{`{"type":"fail","payload":{}}`, "", "intentional failure requested", jobs.StatusFailed},
		{`{"type":"unknown","payload":{}}`, "", "no handler is registered for this job type", jobs.StatusFailed},
		{`{"type":"sleep","payload":{"duration_ms":"x"}}`, "", "invalid payload: unknown field or wrong type", jobs.StatusFailed},
		{`{"type":"sleep","payload":{"duration_ms":2000},"max_attempts":1}`, "", "execution timeout exceeded", jobs.StatusDeadLettered},
		{`{"type":"boom","payload":{},"max_attempts":1}`, "", "handler panicked", jobs.StatusDeadLettered},
	}
	r := handlers.Builtin(10 * time.Second)
	r.Register("boom", func(context.Context, json.RawMessage) (json.RawMessage, error) { panic("boom") })
	var ids []string
	for _, tc := range cases {
		ids = append(ids, add(t, s, tc.body).ID)
	}
	startEngine(t, s, r, "w1", 2)
	for i, tc := range cases {
		j := await(t, s, ids[i], tc.status)
		if j.AttemptCount != 1 || j.StartedAt == nil || j.CompletedAt == nil || j.WorkerID == nil || *j.WorkerID != "w1" ||
			j.CompletedAt.Before(*j.StartedAt) || !j.UpdatedAt.Equal(*j.CompletedAt) {
			t.Errorf("%s: bad bookkeeping %+v", tc.body, j)
		}
		var errText string
		if j.LastError != nil {
			errText = *j.LastError
		}
		if errText != tc.errText || !sameJSON(t, string(j.Result), tc.result) {
			t.Errorf("%s: result=%s error=%q", tc.body, j.Result, errText)
		}
	}

	// The API shows results on a single job and leaves them out of lists.
	e := newEnv(t, dbURL, "")
	if r := e.do("GET", "/api/v1/jobs/"+ids[0], "", nil); !strings.Contains(string(r.body), `"result":{`) ||
		strings.Contains(string(r.body), "claim_id") {
		t.Errorf("get: %s", r.body)
	}
	if r := e.do("GET", "/api/v1/jobs?type=echo", "", nil); !strings.Contains(string(r.body), `"result":null`) {
		t.Errorf("list: %s", r.body)
	}
	e.expect(e.do("POST", "/api/v1/jobs/"+ids[0]+"/cancel", "", nil), 409)
}

func sameJSON(t *testing.T, got, want string) bool {
	t.Helper()
	norm := func(s string) string {
		if s == "" || s == "null" {
			return ""
		}
		var v any
		d := json.NewDecoder(strings.NewReader(s))
		d.UseNumber()
		if err := d.Decode(&v); err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(v)
		return string(b)
	}
	return norm(got) == norm(want)
}

func TestClaimOrderAndEligibility(t *testing.T) {
	s := openStore(t, newSchema(t))
	mk := func(priority int, extra string) string {
		return add(t, s, fmt.Sprintf(`{"type":"echo","payload":{},"priority":%d%s}`, priority, extra)).ID
	}
	low := mk(1, "")
	firstMid := mk(5, "")
	secondMid := mk(5, "")
	high := mk(9, "")
	later := mk(10, `,"scheduled_at":"`+time.Now().Add(time.Hour).Format(time.RFC3339)+`"`)
	cancelled := mk(10, "")
	if _, err := s.Cancel(context.Background(), cancelled); err != nil {
		t.Fatal(err)
	}
	var got []string
	for c := claim(t, s, "w"); c != nil; c = claim(t, s, "w") {
		if c.Job.Status != jobs.StatusRunning || c.Job.AttemptCount != 1 || c.Job.StartedAt == nil || c.ClaimID == "" {
			t.Fatalf("bad claim: %+v", c)
		}
		got = append(got, c.Job.ID)
	}
	if want := []string{high, firstMid, secondMid, low}; !slices.Equal(got, want) {
		t.Fatalf("order %v, want %v", got, want)
	}
	for _, id := range []string{later, cancelled} {
		if j := get(t, s, id); j.AttemptCount != 0 || j.StartedAt != nil {
			t.Errorf("ineligible job was touched: %+v", j)
		}
	}
}

func TestScheduledJobRunsWhenDue(t *testing.T) {
	s := openStore(t, newSchema(t))
	due := time.Now().Add(2 * time.Second).UTC().Truncate(time.Second)
	id := add(t, s, `{"type":"echo","payload":{},"scheduled_at":"`+due.Format(time.RFC3339)+`"}`).ID
	startEngine(t, s, handlers.Builtin(time.Second), "w", 2)
	if j := await(t, s, id, jobs.StatusSucceeded); j.StartedAt.Before(j.ScheduledAt) {
		t.Fatalf("started %v before %v", j.StartedAt, j.ScheduledAt)
	}
}

// Claimers with separate pools race for the same rows.
func TestConcurrentClaimsAreUnique(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	const n = 300
	for range n {
		add(t, s, `{"type":"echo","payload":{}}`)
	}
	stores := []*storage.Store{s, openStore(t, dbURL), openStore(t, dbURL)}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Go(func() {
			for {
				c, err := stores[i%3].Claim(context.Background(), "w", time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if c == nil {
					return
				}
				mu.Lock()
				seen[c.Job.ID]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("%d jobs claimed, want %d", len(seen), n)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("job %s claimed %d times", id, c)
		}
	}
}

func TestClaimSkipsLockedRows(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	first := add(t, s, `{"type":"echo","payload":{},"priority":9}`).ID
	second := add(t, s, `{"type":"echo","payload":{}}`).ID

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE", first); err != nil {
		t.Fatal(err)
	}
	// Without SKIP LOCKED this would block until the statement timeout.
	if c := claim(t, s, "w"); c == nil || c.Job.ID != second {
		t.Fatalf("got %+v, want the unlocked job", c)
	}
}

func TestCancelVersusClaimRace(t *testing.T) {
	s := openStore(t, newSchema(t))
	var claimedCount, cancelledCount int
	for i := range 200 {
		id := add(t, s, `{"type":"echo","payload":{}}`).ID
		var c *jobs.Claim
		var claimErr, cancelErr error
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Go(func() { <-start; c, claimErr = s.Claim(context.Background(), "w", time.Minute) })
		wg.Go(func() { <-start; _, cancelErr = s.Cancel(context.Background(), id) })
		close(start)
		wg.Wait()
		if claimErr != nil {
			t.Fatal(claimErr)
		}
		j := get(t, s, id)
		switch {
		case c != nil && errors.Is(cancelErr, jobs.ErrNotCancellable) && j.Status == jobs.StatusRunning:
			claimedCount++
		case c == nil && cancelErr == nil && j.Status == jobs.StatusCancelled && j.AttemptCount == 0:
			cancelledCount++
		default:
			t.Fatalf("round %d: claim=%v cancel=%v status=%s", i, c != nil, cancelErr, j.Status)
		}
	}
	t.Logf("claim won %d, cancel won %d", claimedCount, cancelledCount)
}

func TestConditionalCompletion(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	ctx := context.Background()
	id := add(t, s, `{"type":"echo","payload":{}}`).ID
	ok := jobs.Outcome{Status: jobs.StatusSucceeded, Result: json.RawMessage(`{"v":1}`)}
	bad := jobs.Outcome{Status: jobs.StatusFailed, Error: "late"}
	const other = "00000000-0000-0000-0000-000000000000"

	if _, err := s.Finish(ctx, id, other, ok); !errors.Is(err, jobs.ErrClaimLost) {
		t.Fatalf("finishing a queued job: %v", err)
	}
	c := claim(t, s, "w")
	if _, err := s.Finish(ctx, id, other, ok); !errors.Is(err, jobs.ErrClaimLost) {
		t.Fatalf("wrong claim: %v", err)
	}
	if _, err := s.Finish(ctx, id, c.ClaimID, jobs.Outcome{Status: jobs.StatusQueued}); err == nil {
		t.Fatal("requeue accepted")
	}
	if _, err := s.Finish(ctx, id, c.ClaimID, ok); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Finish(ctx, id, c.ClaimID, ok); err != nil {
		t.Fatalf("repeating a saved outcome must be harmless: %v", err)
	}
	if _, err := s.Finish(ctx, id, c.ClaimID, bad); !errors.Is(err, jobs.ErrClaimLost) {
		t.Fatalf("overwrite: %v", err)
	}
	if j := get(t, s, id); j.Status != jobs.StatusSucceeded || j.LastError != nil {
		t.Fatalf("%+v", j)
	}
}

func TestDatabaseConstraintsProtectLifecycle(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	id := add(t, s, `{"type":"echo","payload":{}}`).ID
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	for _, set := range []string{
		"status = 'running'", "status = 'succeeded'", "status = 'failed', completed_at = now()",
		"result = '{}'", "claim_id = gen_random_uuid()", "last_error = repeat('a', 1001)",
	} {
		if _, err := conn.Exec(ctx, "UPDATE jobs SET "+set+" WHERE id = $1", id); err == nil {
			t.Errorf("accepted: %s", set)
		}
	}
}

func TestUpgradeFromPhase1(t *testing.T) {
	dbURL := emptySchema(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	first, err := fs.ReadFile(migrations.FS, "0001_create_jobs.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Migrate(ctx, dbURL, fstest.MapFS{"0001_create_jobs.sql": {Data: first}}); err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, dbURL: dbURL}
	e.sql(`INSERT INTO jobs (type, payload) VALUES ('echo', '{"old":true}')`)
	e.sql(`INSERT INTO jobs (type, payload, status, completed_at) VALUES ('echo', '{}', 'cancelled', now())`)

	applied, err := storage.Migrate(ctx, dbURL, migrations.FS)
	if err != nil || !slices.Equal(applied, []string{"0002_worker_execution.sql", "0003_retries_dead_letter.sql", "0004_leases.sql", "0005_fairness.sql", "0006_workers.sql", "0007_stats_index.sql"}) {
		t.Fatalf("applied %v: %v", applied, err)
	}
	s := openStore(t, dbURL)
	if c := claim(t, s, "w"); c == nil || !sameJSON(t, string(c.Job.Payload), `{"old":true}`) {
		t.Fatalf("old queued job not claimable: %+v", c)
	}
}

// The outage starts while a job is executing; the outcome is saved afterwards.
func TestWorkerSurvivesDatabaseOutage(t *testing.T) {
	dbURL := newSchema(t)
	direct := openStore(t, dbURL)
	p, proxied := newProxy(t, dbURL)
	release := make(chan struct{})
	running := make(chan struct{}, 1)
	r := handlers.Builtin(time.Second)
	r.Register("gate", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		running <- struct{}{}
		<-release
		return nil, nil
	})
	id := add(t, direct, `{"type":"gate","payload":{}}`).ID
	startEngine(t, openStore(t, proxied), r, "w", 1)
	<-running
	p.setDown(true)
	close(release)
	time.Sleep(300 * time.Millisecond)
	if j := get(t, direct, id); j.Status != jobs.StatusRunning {
		t.Fatalf("status %s during outage", j.Status)
	}
	p.setDown(false)
	await(t, direct, id, jobs.StatusSucceeded)
	next := add(t, direct, `{"type":"echo","payload":{}}`).ID
	await(t, direct, next, jobs.StatusSucceeded)
}
