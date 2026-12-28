//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

type proc struct {
	cmd    *exec.Cmd
	out    bytes.Buffer
	exited chan error
}

func buildWorker(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "worker")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func startWorker(t *testing.T, bin, dbURL string, extra ...string) *proc {
	t.Helper()
	p := &proc{cmd: exec.Command(bin), exited: make(chan error, 1)}
	p.cmd.Env = append(os.Environ(), append([]string{"DATABASE_URL=" + dbURL, "WORKER_POLL_INTERVAL=50ms",
		"REDIS_ADDR=127.0.0.1:1"}, extra...)...)
	p.cmd.Stdout, p.cmd.Stderr = &p.out, &p.out
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.exited <- p.cmd.Wait() }()
	t.Cleanup(func() { _ = p.cmd.Process.Kill() })
	return p
}

// stop sends SIGTERM and returns the log once the process has exited cleanly.
func (p *proc) stop(t *testing.T) string {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-p.exited:
		if err != nil {
			t.Fatalf("unclean exit: %v\n%s", err, p.out.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("worker did not stop")
	}
	return p.out.String()
}

func TestMultipleWorkerProcesses(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	var ids []string
	for range 200 {
		ids = append(ids, add(t, s, `{"type":"sleep","payload":{"duration_ms":10},"max_attempts":3}`).ID)
	}
	secret := add(t, s, `{"type":"echo","payload":{"card":"SENSITIVE-4242"}}`).ID
	bin := buildWorker(t)
	procs := []*proc{startWorker(t, bin, dbURL), startWorker(t, bin, dbURL), startWorker(t, bin, dbURL)}
	owners := map[string]bool{}
	for _, id := range append(ids, secret) {
		j := await(t, s, id, jobs.StatusSucceeded)
		if j.AttemptCount != 1 {
			t.Fatalf("attempt_count %d", j.AttemptCount)
		}
		owners[*j.WorkerID] = true
	}
	started := map[string]int{}
	for _, p := range procs {
		log := p.stop(t)
		if strings.Contains(log, "SENSITIVE-4242") {
			t.Error("payload was logged")
		}
		for _, line := range strings.Split(log, "\n") {
			var entry struct {
				Msg   string `json:"msg"`
				JobID string `json:"job_id"`
			}
			if json.Unmarshal([]byte(line), &entry) == nil && entry.Msg == "job started" {
				started[entry.JobID]++
			}
		}
	}
	if len(owners) < 2 {
		t.Errorf("only %d process(es) did any work", len(owners))
	}
	if len(started) != 201 {
		t.Errorf("%d jobs started, want 201", len(started))
	}
	for id, n := range started {
		if n != 1 {
			t.Errorf("job %s executed %d times", id, n)
		}
	}
}

func TestWorkerProcessGracefulShutdown(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	bin := buildWorker(t)
	for name, tc := range map[string]struct {
		grace  string
		status jobs.Status
	}{
		"finishes within grace": {"10s", jobs.StatusSucceeded},
		"cancelled after grace": {"200ms", jobs.StatusRetrying},
	} {
		id := add(t, s, `{"type":"sleep","payload":{"duration_ms":1500}}`).ID
		p := startWorker(t, bin, dbURL, "WORKER_CONCURRENCY=1", "WORKER_SHUTDOWN_TIMEOUT="+tc.grace)
		await(t, s, id, jobs.StatusRunning)
		waiting := add(t, s, `{"type":"echo","payload":{}}`).ID
		p.stop(t)
		if j := get(t, s, id); j.Status != tc.status {
			t.Errorf("%s: status %s", name, j.Status)
		}
		if j := get(t, s, waiting); j.Status != jobs.StatusQueued {
			t.Errorf("%s: claimed during shutdown (%s)", name, j.Status)
		}
		(&env{t: t, dbURL: dbURL}).sql("DELETE FROM jobs")
	}
}

// A killed worker's job is recovered and finished by another process.
func TestKilledWorkerJobIsRecovered(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	bin := buildWorker(t)
	// The job outlasts the lease, so the replacement must renew it. A much
	// shorter lease leaves too little time per renewal on a slow disk.
	fast := []string{"WORKER_LEASE_DURATION=3s", "WORKER_RETRY_BASE_DELAY=50ms"}
	id := add(t, s, `{"type":"sleep","payload":{"duration_ms":4000}}`).ID
	p := startWorker(t, bin, dbURL, fast...)
	first := await(t, s, id, jobs.StatusRunning)
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-p.exited

	replacement := startWorker(t, bin, dbURL, fast...)
	j := await(t, s, id, jobs.StatusSucceeded)
	log := replacement.stop(t)
	if j.AttemptCount != 2 || *j.WorkerID == *first.WorkerID {
		t.Fatalf("attempts %d; failures %+v\n%s", j.AttemptCount, failures(t, s, id), log)
	}
	f := failures(t, s, id)
	if len(f) != 1 || f[0].Kind != jobs.FailureLeaseExpired || *f[0].WorkerID != *first.WorkerID {
		t.Fatalf("%+v", f)
	}
}
