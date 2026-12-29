// Command bench measures job throughput of the real worker engine against a
// throwaway schema, so queued application jobs are never touched.
//
// Set BENCH_DATABASE_URL to a database whose role may CREATE schemas. Run with
// -h for options. All workloads are synthetic. Scenarios:
//
//	throughput  drain a backlog of echo jobs with 1 or more worker processes
//	backlog     time single operations against a large queue
//	latency     end-to-end latency at a fixed submission rate
//	submit      concurrent HTTP submission, including duplicate keys
//	chaos       kill a worker, interrupt the database, exercise retries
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
	scenario := flag.String("scenario", "throughput", "throughput, backlog, latency, submit or chaos")
	sizes := flag.String("sizes", "10000,100000", "backlog: queue sizes")
	rate := flag.Int("rate", 200, "latency: submissions per second")
	seconds := flag.Int("seconds", 20, "latency: how long to submit")
	record := flag.Bool("record", false, "internal: child records executions in the database")
	jobCount := flag.Int("jobs", 1000, "jobs per run (at least 1000 for a comparable result)")
	slots := flag.String("slots", "1,2,4,8", "slot counts to test in one process")
	processes := flag.String("processes", "2x4,4x2", "extra PROCESSESxSLOTS runs; empty to skip")
	child := flag.Int("child-slots", 0, "internal: run as a worker process")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	if *child > 0 {
		err = runChild(ctx, *child, *record)
	} else {
		err = withSchema(ctx, func(ctx context.Context, conn *pgx.Conn, dbURL string) error {
			switch *scenario {
			case "throughput":
				return runThroughput(ctx, dbURL, *jobCount, *slots, *processes)
			case "backlog":
				return runBacklog(ctx, conn, dbURL, *sizes)
			case "latency":
				return runLatency(ctx, conn, dbURL, *rate, *seconds)
			case "submit":
				return runSubmit(ctx, conn, dbURL, *jobCount)
			case "chaos":
				return runChaos(ctx, conn, dbURL, *jobCount)
			}
			return fmt.Errorf("unknown scenario %q", *scenario)
		})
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

// withSchema runs fn against a freshly migrated schema and drops it afterwards.
func withSchema(ctx context.Context, fn func(context.Context, *pgx.Conn, string) error) (err error) {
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
	sconn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return err
	}
	defer func() { _ = sconn.Close(context.Background()) }()
	return fn(ctx, sconn, dbURL)
}

func runThroughput(ctx context.Context, dbURL string, jobCount int, slots, processes string) error {
	configs, err := parseConfigs(slots, processes)
	if err != nil {
		return err
	}
	if jobCount < 1 {
		return errors.New("-jobs must be positive")
	}
	fmt.Printf("workload: %d echo jobs per run, seeded with one SQL insert, poll interval %s, DB pool per process = min(slots+1, 10)\n", jobCount, pollInterval)
	fmt.Print("run ms columns: claim to saved outcome, per job (p50/p95/p99)\n\n")
	fmt.Println("procs x slots | jobs | succeeded | failed | remaining | duplicates | process s | jobs/s | speedup | run ms")
	fmt.Println("--------------|------|-----------|--------|-----------|------------|-----------|--------|---------|-------")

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
		fmt.Printf("%13s | %d | %d | %d | %d | %d | %.2f | %.0f | %s | %s\n",
			fmt.Sprintf("%d x %d", c.processes, c.slots), jobCount, r.succeeded, r.failed, r.remaining,
			r.duplicates, r.process.Seconds(), rate, speedup, r.runMS)
		if r.succeeded != jobCount || r.duplicates != 0 || r.executed != jobCount {
			return fmt.Errorf("%dx%d: run was not clean (%d distinct executions)", c.processes, c.slots, r.executed)
		}
	}
	return nil
}

type result struct {
	succeeded, failed, remaining, executed, duplicates int
	process                                            time.Duration
	runMS                                              string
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

	if err := seed(ctx, conn, jobCount); err != nil {
		return r, err
	}

	// Workers connect first and start together, so startup is not timed.
	procs, err := startChildren(ctx, dbURL, c, false)
	defer killChildren(procs)
	if err != nil {
		return r, err
	}

	began := time.Now()
	for _, p := range procs {
		if _, err := io.WriteString(p.in, "go\n"); err != nil {
			return r, err
		}
	}
	deadline := began.Add(30 * time.Minute)
	for {
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE status IN ('queued','running')").Scan(&r.remaining); err != nil {
			return r, err
		}
		if r.remaining == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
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
	if err != nil {
		return r, err
	}
	r.runMS, err = percentiles(ctx, conn, "completed_at - started_at")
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

func runChild(parent context.Context, slots int, record bool) error {
	store, err := openStore(parent, os.Getenv("BENCH_DATABASE_URL"), slots)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(parent); err != nil {
		return err
	}
	audit := &auditStore{Store: store}
	registry := handlers.Builtin(time.Minute)
	lease := 30 * time.Second
	if record {
		lease = chaosLease
		closeDB, err := recordingHandlers(parent, registry)
		if err != nil {
			return err
		}
		defer closeDB()
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	engine := worker.New(audit, registry, log, worker.Options{
		Lease: lease, RetryBase: 50 * time.Millisecond, RetryMax: 200 * time.Millisecond,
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
