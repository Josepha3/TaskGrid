// Command bench measures job throughput of the real worker engine against a
// throwaway schema, so queued application jobs are never touched.
//
// Set BENCH_DATABASE_URL to a database whose role may CREATE schemas. Run with
// -h for options. Each execution is recorded in memory by a benchmark-only
// handler, which is how duplicate executions are detected.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
	"github.com/Josepha3/TaskGrid/internal/storage"
	"github.com/Josepha3/TaskGrid/internal/worker"
	"github.com/Josepha3/TaskGrid/migrations"
)

const pollInterval = 20 * time.Millisecond

type config struct {
	processes, slots int
}

func main() {
	jobCount := flag.Int("jobs", 1000, "jobs per run (at least 1000 for a comparable result)")
	slots := flag.String("slots", "1,2,4,8", "slot counts to test in one process")
	processes := flag.String("processes", "2x4,4x2", "extra PROCESSESxSLOTS runs; empty to skip")
	child := flag.Int("child-slots", 0, "internal: run as a worker process")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	if *child > 0 {
		err = runChild(ctx, *child)
	} else {
		err = runAll(ctx, *jobCount, *slots, *processes)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func parseConfigs(slots, processes string) ([]config, error) {
	var out []config
	for _, spec := range append(strings.Split(slots, ","), strings.Split(processes, ",")...) {
		if spec == "" {
			continue
		}
		c := config{processes: 1}
		p, s, multi := strings.Cut(spec, "x")
		if !multi {
			s = p
		}
		var err1, err2 error
		c.slots, err1 = strconv.Atoi(s)
		if multi {
			c.processes, err2 = strconv.Atoi(p)
		}
		if err1 != nil || err2 != nil || c.slots < 1 || c.slots > 256 || c.processes < 1 || c.processes > 64 {
			return nil, fmt.Errorf("invalid configuration %q", spec)
		}
		out = append(out, c)
	}
	return out, nil
}

func runAll(ctx context.Context, jobCount int, slots, processes string) (err error) {
	configs, err := parseConfigs(slots, processes)
	if err != nil {
		return err
	}
	if jobCount < 1 {
		return errors.New("-jobs must be positive")
	}
	base := os.Getenv("BENCH_DATABASE_URL")
	u, perr := url.Parse(base)
	if base == "" || perr != nil {
		return errors.New("BENCH_DATABASE_URL must be a postgres:// URL")
	}

	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	schema := "bench_" + strings.ToLower(rand.Text()[:12])
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		return fmt.Errorf("create schema: %w", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		c, cerr := pgx.Connect(ctx, base)
		if cerr == nil {
			defer func() { _ = c.Close(ctx) }()
			_, cerr = c.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		}
		if cerr != nil {
			err = errors.Join(err, fmt.Errorf("drop schema %s: %w", schema, cerr))
		}
	}()

	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	dbURL := u.String()
	if _, err := storage.Migrate(ctx, dbURL, migrations.FS); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	var version, syncCommit string
	if err := conn.QueryRow(ctx, "SELECT current_setting('server_version'), current_setting('synchronous_commit')").Scan(&version, &syncCommit); err != nil {
		return err
	}
	fmt.Printf("environment: %s/%s, %d logical CPUs, %s, %s, PostgreSQL %s, synchronous_commit=%s\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), cpuModel(), runtime.Version(), version, syncCommit)
	fmt.Printf("workload: %d echo jobs per run, poll interval %s, DB pool per process = min(slots+1, 10)\n\n", jobCount, pollInterval)
	fmt.Println("procs x slots | submitted | succeeded | failed | remaining | duplicates | submit s | process s | jobs/s | speedup")
	fmt.Println("--------------|-----------|-----------|--------|-----------|------------|----------|-----------|--------|--------")

	var baseline float64
	for _, c := range configs {
		r, err := measure(ctx, dbURL, c, jobCount)
		if err != nil {
			return fmt.Errorf("%dx%d: %w", c.processes, c.slots, err)
		}
		rate := float64(r.succeeded+r.failed) / r.process.Seconds()
		if c.processes == 1 && c.slots == 1 {
			baseline = rate
		}
		speedup := "n/a"
		if baseline > 0 {
			speedup = fmt.Sprintf("%.2fx", rate/baseline)
		}
		fmt.Printf("%13s | %9d | %9d | %6d | %9d | %10d | %8.2f | %9.2f | %6.0f | %s\n",
			fmt.Sprintf("%d x %d", c.processes, c.slots), jobCount, r.succeeded, r.failed, r.remaining,
			r.duplicates, r.submit.Seconds(), r.process.Seconds(), rate, speedup)
		if r.succeeded != jobCount || r.duplicates != 0 || r.executed != jobCount {
			return fmt.Errorf("%dx%d: run was not clean (%d distinct executions)", c.processes, c.slots, r.executed)
		}
	}
	return nil
}

type result struct {
	succeeded, failed, remaining, executed, duplicates int
	submit, process                                    time.Duration
}

func openStore(ctx context.Context, dbURL string, slots int) (*storage.Store, error) {
	return storage.Open(ctx, dbURL, storage.Options{
		MaxConns:         int32(min(slots+1, 10)),
		ConnectTimeout:   5 * time.Second,
		StatementTimeout: 10 * time.Second,
	}, migrations.FS)
}

func measure(ctx context.Context, dbURL string, c config, jobCount int) (result, error) {
	var r result
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return r, err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "TRUNCATE jobs"); err != nil {
		return r, err
	}

	store, err := openStore(ctx, dbURL, 8)
	if err != nil {
		return r, err
	}
	began := time.Now()
	for i := range jobCount {
		n := jobs.NewJob{Type: "echo", Payload: json.RawMessage(`{"n":` + strconv.Itoa(i) + `}`), Priority: 5, MaxAttempts: 3}
		if _, _, err := store.Create(ctx, n, ""); err != nil {
			store.Close()
			return r, fmt.Errorf("submit: %w", err)
		}
	}
	r.submit = time.Since(began)
	store.Close()
	if _, err := conn.Exec(ctx, "ANALYZE jobs"); err != nil {
		return r, err
	}

	// Workers connect first and start together, so startup is not timed.
	exe, err := os.Executable()
	if err != nil {
		return r, err
	}
	type process struct {
		cmd *exec.Cmd
		in  io.WriteCloser
		out *bufio.Reader
	}
	var procs []process
	defer func() {
		for _, p := range procs {
			if p.cmd.ProcessState == nil {
				_ = p.cmd.Process.Kill()
				_ = p.cmd.Wait()
			}
		}
	}()
	for range c.processes {
		cmd := exec.CommandContext(ctx, exe, "-child-slots", strconv.Itoa(c.slots))
		cmd.Env = append(os.Environ(), "BENCH_DATABASE_URL="+dbURL)
		cmd.Stderr = os.Stderr
		in, err := cmd.StdinPipe()
		if err != nil {
			return r, err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			return r, err
		}
		if err := cmd.Start(); err != nil {
			return r, err
		}
		p := process{cmd, in, bufio.NewReader(out)}
		procs = append(procs, p)
		if line, err := p.out.ReadString('\n'); err != nil || line != "ready\n" {
			return r, fmt.Errorf("worker process did not become ready: %v", err)
		}
	}

	began = time.Now()
	for _, p := range procs {
		if _, err := io.WriteString(p.in, "go\n"); err != nil {
			return r, err
		}
	}
	deadline := began.Add(5 * time.Minute)
	for {
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE status IN ('queued','running')").Scan(&r.remaining); err != nil {
			return r, err
		}
		if r.remaining == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.process = time.Since(began)

	seen := map[string]int{}
	for _, p := range procs {
		if err := p.in.Close(); err != nil { // tells the process to stop
			return r, err
		}
		var ids []string
		if err := json.NewDecoder(p.out).Decode(&ids); err != nil {
			return r, fmt.Errorf("reading audit: %w", err)
		}
		if err := p.cmd.Wait(); err != nil {
			return r, err
		}
		for _, id := range ids {
			seen[id]++
		}
	}
	r.executed = len(seen)
	for _, n := range seen {
		r.duplicates += n - 1
	}
	err = conn.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status = 'succeeded'),
		count(*) FILTER (WHERE status = 'failed') FROM jobs`).Scan(&r.succeeded, &r.failed)
	return r, err
}

// auditStore records every claim that reaches a handler.
type auditStore struct {
	*storage.Store
	mu  sync.Mutex
	ids []string
}

func (a *auditStore) Finish(ctx context.Context, jobID, claimID string, o jobs.Outcome) (jobs.Status, error) {
	status, err := a.Store.Finish(ctx, jobID, claimID, o)
	if err == nil || errors.Is(err, jobs.ErrClaimLost) {
		a.mu.Lock()
		a.ids = append(a.ids, jobID)
		a.mu.Unlock()
	}
	return status, err
}

func runChild(parent context.Context, slots int) error {
	store, err := openStore(parent, os.Getenv("BENCH_DATABASE_URL"), slots)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(parent); err != nil {
		return err
	}
	audit := &auditStore{Store: store}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	engine := worker.New(audit, handlers.Builtin(time.Second), log, worker.Options{
		ID: fmt.Sprintf("bench-%d", os.Getpid()), Concurrency: slots, PollInterval: pollInterval,
		JobTimeout: 10 * time.Second, ShutdownGrace: 10 * time.Second, FinalizeTimeout: 5 * time.Second,
		DBTimeout: 16 * time.Second, MaxBackoff: time.Second,
	})

	in := bufio.NewReader(os.Stdin)
	fmt.Println("ready")
	if _, err := in.ReadString('\n'); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	go func() { _, _ = io.Copy(io.Discard, in); cancel() }()
	if err := engine.Run(ctx); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(audit.ids)
}

func cpuModel() string {
	b, err := os.ReadFile("/proc/cpuinfo")
	if err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if name, value, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(name) == "model name" {
				return strings.TrimSpace(value)
			}
		}
	}
	return "unknown CPU"
}
