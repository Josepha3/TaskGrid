//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
)

func TestWorkerRegistry(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	e := newEnv(t, dbURL, "")
	list := func() map[string]jobs.WorkerInfo {
		r := e.do("GET", "/api/v1/workers", "", nil)
		e.expect(r, 200)
		var body struct{ Workers []jobs.WorkerInfo }
		if err := json.Unmarshal(r.body, &body); err != nil || body.Workers == nil {
			t.Fatalf("%s", r.body)
		}
		out := map[string]jobs.WorkerInfo{}
		for _, w := range body.Workers {
			out[w.ID] = w
		}
		return out
	}
	await := func(n int) map[string]jobs.WorkerInfo {
		deadline := time.Now().Add(5 * time.Second)
		for {
			if got := list(); len(got) == n {
				return got
			}
			if time.Now().After(deadline) {
				t.Fatalf("workers: %v", list())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	stopA := startEngine(t, s, handlers.Builtin(time.Second), "a", 2)
	stopB := startEngine(t, s, handlers.Builtin(time.Second), "b", 3)
	got := await(2)
	if got["b"].Concurrency != 3 || got["a"].Status != "active" || len(got["a"].JobTypes) != 4 {
		t.Fatalf("%+v", got)
	}
	stopA()
	stopB()
	await(0)

	// A worker that vanishes is shown as lost, then forgotten.
	ctx := context.Background()
	if err := s.Beat(ctx, jobs.WorkerInfo{ID: "gone", Concurrency: 1, JobTypes: []string{}}, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if w := list()["gone"]; w.Status != "lost" {
		t.Fatalf("%+v", w)
	}
	e.sql("UPDATE workers SET expires_at = now() - interval '2 hours'")
	if _, err := s.Recover(ctx, 1); err != nil {
		t.Fatal(err)
	}
	await(0)
}
