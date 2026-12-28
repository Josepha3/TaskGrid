//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
	"github.com/Josepha3/TaskGrid/internal/storage"
	"github.com/Josepha3/TaskGrid/migrations"
)

const submission = `{"type":"example_task","payload":{"message":"Hello TaskGrid"},"priority":5,"max_attempts":3}`

func TestCreateAndGet(t *testing.T) {
	e := newEnv(t, newSchema(t), "")
	r := e.do("POST", "/api/v1/jobs", submission, nil)
	e.expect(r, 201)
	created := e.job(r)
	if created.Status != jobs.StatusQueued || created.AttemptCount != 0 || created.StartedAt != nil ||
		created.CompletedAt != nil || created.IdempotencyKey != nil || created.CreatedAt.IsZero() {
		t.Fatalf("unexpected job: %+v", created)
	}
	if got := r.header.Get("Location"); got != "/api/v1/jobs/"+created.ID {
		t.Errorf("Location = %q", got)
	}
	r = e.do("GET", "/api/v1/jobs/"+created.ID, "", nil)
	e.expect(r, 200)
	var payload map[string]string
	if err := json.Unmarshal(e.job(r).Payload, &payload); err != nil || payload["message"] != "Hello TaskGrid" {
		t.Errorf("payload lost: %s", r.body)
	}
}

func TestMissingAndInvalidRequests(t *testing.T) {
	e := newEnv(t, newSchema(t), "")
	missing := "/api/v1/jobs/00000000-0000-0000-0000-000000000000"
	e.expect(e.do("GET", missing, "", nil), 404)
	e.expect(e.do("POST", missing+"/cancel", "", nil), 404)
	e.expect(e.do("POST", "/api/v1/jobs", `{"type":`, nil), 400)
	e.expect(e.do("POST", "/api/v1/jobs", `{"type":"t","payload":{},"priority":99}`, nil), 400)
	e.expect(e.do("POST", "/api/v1/jobs", `{"type":"t","payload":{"x":"`+strings.Repeat("a", 5000)+`"}}`, nil), 413)
	// Would expand enormously inside jsonb.
	e.expect(e.do("POST", "/api/v1/jobs", `{"type":"t","payload":{"n":1e1000000}}`, nil), 400)
	e.expect(e.do("POST", "/api/v1/jobs", submission, map[string]string{"Idempotency-Key": strings.Repeat("k", 256)}), 400)
	if n := e.count(); n != 0 {
		t.Fatalf("rejected requests stored %d jobs", n)
	}
}

func TestListFilteringAndPagination(t *testing.T) {
	e := newEnv(t, newSchema(t), "")
	var all []string
	for i := range 7 {
		typ := "email"
		if i%2 == 1 {
			typ = "report"
		}
		all = append(all, e.create(fmt.Sprintf(`{"type":%q,"payload":{"i":%d}}`, typ, i)).ID)
	}
	e.expect(e.do("POST", "/api/v1/jobs/"+all[0]+"/cancel", "", nil), 200)

	list := func(query string) (ids []string, next *string) {
		r := e.do("GET", "/api/v1/jobs"+query, "", nil)
		e.expect(r, 200)
		var out struct {
			Jobs       []jobs.Job `json:"jobs"`
			NextCursor *string    `json:"next_cursor"`
		}
		if err := json.Unmarshal(r.body, &out); err != nil || out.Jobs == nil {
			t.Fatalf("bad list: %s", r.body)
		}
		for _, j := range out.Jobs {
			ids = append(ids, j.ID)
		}
		return ids, out.NextCursor
	}

	var paged []string
	query := "?limit=3"
	for range 10 {
		ids, next := list(query)
		paged = append(paged, ids...)
		if next == nil {
			break
		}
		query = "?limit=3&cursor=" + *next
	}
	newestFirst := slices.Clone(all)
	slices.Reverse(newestFirst)
	if !slices.Equal(paged, newestFirst) {
		t.Fatalf("pages = %v, want %v", paged, newestFirst)
	}

	for query, want := range map[string]int{
		"?status=queued": 6, "?status=cancelled": 1, "?status=running": 0,
		"?type=email": 4, "?type=report": 3, "?type=email&status=queued": 3, "?type=none": 0,
	} {
		if ids, _ := list(query); len(ids) != want {
			t.Errorf("%s: %d jobs, want %d", query, len(ids), want)
		}
	}
	if _, next := list("?limit=7"); next != nil {
		t.Error("exactly full last page must not offer a next cursor")
	}
}

func TestCancel(t *testing.T) {
	e := newEnv(t, newSchema(t), "")
	id := e.create(submission).ID
	r := e.do("POST", "/api/v1/jobs/"+id+"/cancel", "", nil)
	e.expect(r, 200)
	if j := e.job(r); j.Status != jobs.StatusCancelled || j.CompletedAt == nil {
		t.Fatalf("unexpected job: %s", r.body)
	}
	e.expect(e.do("POST", "/api/v1/jobs/"+id+"/cancel", "", nil), 409)
}

func TestCancelNonQueuedStates(t *testing.T) {
	dbURL := newSchema(t)
	e := newEnv(t, dbURL, "")
	for _, status := range []jobs.Status{jobs.StatusRunning, jobs.StatusSucceeded, jobs.StatusFailed, jobs.StatusDeadLettered} {
		id := e.create(submission).ID
		// No API produces these states yet, so set them directly.
		// The extra columns satisfy the lifecycle constraints added in 0002.
		e.sql(`UPDATE jobs SET status = $1, claim_id = gen_random_uuid(), worker_id = 'test',
			started_at = now(), lease_expires_at = now(), last_error = 'x',
			completed_at = CASE WHEN $1 IN ('succeeded','failed','dead_lettered') THEN now() END
			WHERE id = $2`, string(status), id)
		e.expect(e.do("POST", "/api/v1/jobs/"+id+"/cancel", "", nil), 409)
		if got := e.job(e.do("GET", "/api/v1/jobs/"+id, "", nil)).Status; got != status {
			t.Errorf("status changed from %s to %s", status, got)
		}
	}
}

func TestConcurrentCancel(t *testing.T) {
	e := newEnv(t, newSchema(t), "")
	id := e.create(submission).ID
	counts := parallel(t, 40, func() (response, error) {
		return do("POST", e.url+"/api/v1/jobs/"+id+"/cancel", "", nil)
	})
	if counts[200] != 1 || counts[409] != 39 {
		t.Fatalf("statuses %v, want one 200 and 39 409s", counts)
	}
}

func TestIdempotency(t *testing.T) {
	e := newEnv(t, newSchema(t), "")
	key := map[string]string{"Idempotency-Key": "order-42"}
	first := e.do("POST", "/api/v1/jobs", submission, key)
	e.expect(first, 201)

	// Same meaning, different formatting.
	replay := e.do("POST", "/api/v1/jobs",
		`{"payload":{"message":"Hello TaskGrid"},"type":"example_task"}`, key)
	e.expect(replay, 200)
	if e.job(replay).ID != e.job(first).ID || replay.header.Get("Idempotency-Replayed") != "true" {
		t.Fatalf("replay did not return the original: %s", replay.body)
	}

	for _, body := range []string{
		`{"type":"other","payload":{"message":"Hello TaskGrid"}}`,
		`{"type":"example_task","payload":{"message":"changed"}}`,
		`{"type":"example_task","payload":{"message":"Hello TaskGrid"},"priority":1}`,
		`{"type":"example_task","payload":{"message":"Hello TaskGrid"},"max_attempts":1}`,
	} {
		e.expect(e.do("POST", "/api/v1/jobs", body, key), 409)
	}
	if n := e.count(); n != 1 {
		t.Fatalf("%d jobs stored, want 1", n)
	}
	// Without a key, identical requests are distinct jobs.
	e.create(submission)
	e.create(submission)
	if n := e.count(); n != 3 {
		t.Fatalf("%d jobs stored, want 3", n)
	}
}

func TestConcurrentDuplicateSubmissions(t *testing.T) {
	dbURL := newSchema(t)
	// Two handlers with separate pools stand in for two API replicas.
	a, b := newEnv(t, dbURL, ""), newEnv(t, dbURL, "")
	for round := range 5 {
		key := map[string]string{"Idempotency-Key": fmt.Sprintf("race-%d", round)}
		var mu sync.Mutex
		var n int
		ids := map[string]bool{}
		counts := parallel(t, 40, func() (response, error) {
			mu.Lock()
			n++
			target := []*env{a, b}[n%2].url
			mu.Unlock()
			r, err := do("POST", target+"/api/v1/jobs", submission, key)
			var j jobs.Job
			if err == nil && json.Unmarshal(r.body, &j) == nil {
				mu.Lock()
				ids[j.ID] = true
				mu.Unlock()
			}
			return r, err
		})
		if counts[201] != 1 || counts[200] != 39 || len(ids) != 1 {
			t.Fatalf("round %d: statuses %v, %d ids", round, counts, len(ids))
		}
		if got := a.count(); got != round+1 {
			t.Fatalf("round %d: %d rows", round, got)
		}
	}
}

func TestConcurrentConflictingSubmissions(t *testing.T) {
	e := newEnv(t, newSchema(t), "")
	var mu sync.Mutex
	var n int
	counts := parallel(t, 20, func() (response, error) {
		mu.Lock()
		n++
		body := fmt.Sprintf(`{"type":"t","payload":{"v":%d}}`, n)
		mu.Unlock()
		return do("POST", e.url+"/api/v1/jobs", body, map[string]string{"Idempotency-Key": "one"})
	})
	if counts[201] != 1 || counts[409] != 19 || e.count() != 1 {
		t.Fatalf("statuses %v, rows %d", counts, e.count())
	}
}

func TestRedisUnavailable(t *testing.T) {
	e := newEnv(t, newSchema(t), "127.0.0.1:1") // nothing listens on port 1
	e.create(submission)
	r := e.do("GET", "/health/ready", "", nil)
	e.expect(r, 200)
	if !strings.Contains(string(r.body), `"redis":"unavailable`) {
		t.Errorf("redis outage not reported: %s", r.body)
	}
}

func TestPostgresUnavailable(t *testing.T) {
	dbURL := newSchema(t)
	p, proxied := newProxy(t, dbURL)
	e := newEnv(t, proxied, "")
	direct := newEnv(t, dbURL, "")
	id := e.create(submission).ID
	e.expect(e.do("GET", "/health/ready", "", nil), 200)

	p.setDown(true)
	key := map[string]string{"Idempotency-Key": "during-outage"}
	for _, r := range []response{
		e.do("POST", "/api/v1/jobs", submission, nil),
		e.do("POST", "/api/v1/jobs", submission, key),
		e.do("GET", "/api/v1/jobs", "", nil),
		e.do("GET", "/api/v1/jobs/"+id, "", nil),
		e.do("POST", "/api/v1/jobs/"+id+"/cancel", "", nil),
		e.do("GET", "/health/ready", "", nil),
	} {
		e.expect(r, 503)
	}
	e.expect(e.do("GET", "/health/live", "", nil), 200)
	if n := direct.count(); n != 1 {
		t.Fatalf("%d rows after outage, want 1", n)
	}

	p.setDown(false)
	// The pool discards dead connections and reconnects.
	deadline := time.Now().Add(10 * time.Second)
	for e.do("GET", "/health/ready", "", nil).status != 200 {
		if time.Now().After(deadline) {
			t.Fatal("did not recover")
		}
		time.Sleep(100 * time.Millisecond)
	}
	e.expect(e.do("POST", "/api/v1/jobs", submission, key), 201)
}

func TestNotReadyWithoutMigrations(t *testing.T) {
	dbURL := newSchema(t)
	e := newEnv(t, dbURL, "")
	e.sql("DELETE FROM schema_migrations")
	e.expect(e.do("GET", "/health/ready", "", nil), 503)
}

func TestMigrateIsRepeatableAndDetectsEdits(t *testing.T) {
	dbURL := newSchema(t) // already migrated once
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			applied, err := storage.Migrate(ctx, dbURL, migrations.FS)
			if err != nil || len(applied) != 0 {
				t.Errorf("rerun: applied=%v err=%v", applied, err)
			}
		}()
	}
	wg.Wait()
	newEnv(t, dbURL, "").sql("UPDATE schema_migrations SET checksum = 'x'")
	if _, err := storage.Migrate(ctx, dbURL, migrations.FS); err == nil {
		t.Fatal("modified migration not detected")
	}
}

// parallel releases n calls at once and tallies the response statuses.
func parallel(t *testing.T, n int, call func() (response, error)) map[int]int {
	t.Helper()
	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := map[int]int{}
	start := make(chan struct{})
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r, err := call()
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			counts[r.status]++
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	return counts
}
