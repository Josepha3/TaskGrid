package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Josepha3/TaskGrid/internal/api"
	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// seed empties the queue and bulk-inserts n due echo jobs of mixed priority.
func seed(ctx context.Context, conn *pgx.Conn, n int) error {
	if _, err := conn.Exec(ctx, "TRUNCATE jobs CASCADE"); err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, `INSERT INTO jobs (type, payload, priority)
		SELECT 'echo', jsonb_build_object('n', i), i % 10 FROM generate_series(1, $1::int) i`, n); err != nil {
		return fmt.Errorf("seed: %w", err)
	}
	_, err := conn.Exec(ctx, "ANALYZE jobs")
	return err
}

func percentiles(ctx context.Context, conn *pgx.Conn, interval string) (string, error) {
	var v []float64
	// interval is a constant expression from this program, never user input.
	err := conn.QueryRow(ctx, `SELECT percentile_cont(ARRAY[0.5,0.95,0.99]) WITHIN GROUP
		(ORDER BY EXTRACT(EPOCH FROM `+interval+`)::float8 * 1000) FROM jobs WHERE completed_at IS NOT NULL`).Scan(&v)
	if err != nil || len(v) != 3 {
		return "n/a", err
	}
	return fmt.Sprintf("%.1f/%.1f/%.1f", v[0], v[1], v[2]), nil
}

func summary(d []time.Duration) string {
	if len(d) == 0 {
		return "n/a"
	}
	slices.Sort(d)
	at := func(p float64) float64 { return float64(d[int(p*float64(len(d)-1))].Microseconds()) / 1000 }
	return fmt.Sprintf("p50 %.2f ms, p95 %.2f ms, p99 %.2f ms", at(.5), at(.95), at(.99))
}

type process struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Reader
}

// startChildren starts worker processes and waits until each is connected. They
// begin working when "go" is written to them.
func startChildren(ctx context.Context, dbURL string, c config, record bool) ([]process, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	var procs []process
	for range c.processes {
		cmd := exec.CommandContext(ctx, exe, "-child-slots", strconv.Itoa(c.slots), "-record="+strconv.FormatBool(record))
		cmd.Env = append(os.Environ(), "BENCH_DATABASE_URL="+dbURL)
		// A database outage makes workers log many errors; that is expected.
		if !record {
			cmd.Stderr = os.Stderr
		}
		in, err := cmd.StdinPipe()
		if err != nil {
			return procs, err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			return procs, err
		}
		if err := cmd.Start(); err != nil {
			return procs, err
		}
		p := process{cmd, in, bufio.NewReader(out)}
		procs = append(procs, p)
		if line, err := p.out.ReadString('\n'); err != nil || line != "ready\n" {
			return procs, fmt.Errorf("worker process did not become ready: %v", err)
		}
	}
	return procs, nil
}

func goChildren(procs []process) error {
	for _, p := range procs {
		if _, err := io.WriteString(p.in, "go\n"); err != nil {
			return err
		}
	}
	return nil
}

func killChildren(procs []process) {
	for _, p := range procs {
		if p.cmd.ProcessState == nil {
			_ = p.cmd.Process.Kill()
			_ = p.cmd.Wait()
		}
	}
}

// runBacklog times individual operations with a large queue behind them.
func runBacklog(ctx context.Context, conn *pgx.Conn, dbURL, sizes string) error {
	store, err := openStore(ctx, dbURL, 4)
	if err != nil {
		return err
	}
	defer store.Close()
	for _, field := range strings.Split(sizes, ",") {
		n, err := strconv.Atoi(field)
		if err != nil || n < 1000 || n > 5_000_000 {
			return fmt.Errorf("invalid size %q", field)
		}
		began := time.Now()
		if err := seed(ctx, conn, n); err != nil {
			return err
		}
		fmt.Printf("\nbacklog of %d jobs (seeded by SQL in %.1fs)\n", n, time.Since(began).Seconds())
		timed := func(name string, times int, fn func() error) error {
			var d []time.Duration
			for range times {
				t := time.Now()
				if err := fn(); err != nil {
					return fmt.Errorf("%s: %w", name, err)
				}
				d = append(d, time.Since(t))
			}
			fmt.Printf("  %-22s %s (%d samples)\n", name, summary(d), times)
			return nil
		}
		err = errors.Join(
			timed("claim and finish", 500, func() error {
				c, err := store.Claim(ctx, "bench", time.Minute)
				if err != nil || c == nil {
					return fmt.Errorf("claim: %v", err)
				}
				_, err = store.Finish(ctx, c.Job.ID, c.ClaimID, jobs.Outcome{Status: jobs.StatusSucceeded, Result: []byte(`{}`)})
				return err
			}),
			timed("queue depth (cap 100k)", 20, func() error { _, err := store.QueueDepth(ctx, 100000); return err }),
			timed("statistics", 10, func() error { _, err := store.Stats(ctx); return err }),
			timed("list 50 newest", 20, func() error {
				_, _, err := store.List(ctx, jobs.ListFilter{Limit: 50})
				return err
			}),
		)
		if err != nil {
			return err
		}
		// The same number of delayed jobs, all of higher priority than the due
		// ones: claims have to get past them.
		if _, err := conn.Exec(ctx, `INSERT INTO jobs (type, payload, priority, scheduled_at)
			SELECT 'echo', '{}', 10, now() + interval '1 day' FROM generate_series(1, $1::int)`, n); err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, "ANALYZE jobs"); err != nil {
			return err
		}
		if err := timed("claim, delayed ahead", 100, func() error {
			c, err := store.Claim(ctx, "bench", time.Minute)
			if err != nil || c == nil {
				return fmt.Errorf("claim: %v", err)
			}
			_, err = store.Finish(ctx, c.Job.ID, c.ClaimID, jobs.Outcome{Status: jobs.StatusSucceeded, Result: []byte(`{}`)})
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

// runLatency submits at a steady rate and reports how long jobs took.
func runLatency(ctx context.Context, conn *pgx.Conn, dbURL string, rate, seconds int) error {
	if rate < 1 || rate > 5000 || seconds < 1 || seconds > 600 {
		return errors.New("-rate must be 1..5000 and -seconds 1..600")
	}
	store, err := openStore(ctx, dbURL, 9)
	if err != nil {
		return err
	}
	defer store.Close()
	for _, c := range []config{{1, 4}, {4, 4}} {
		if _, err := conn.Exec(ctx, "TRUNCATE jobs CASCADE"); err != nil {
			return err
		}
		procs, err := startChildren(ctx, dbURL, c, false)
		if err == nil {
			err = goChildren(procs)
		}
		if err != nil {
			killChildren(procs)
			return err
		}
		var wg sync.WaitGroup
		gap := time.Second / time.Duration(rate)
		began := time.Now()
		total := rate * seconds
		var failed error
		var mu sync.Mutex
		for i := range total {
			time.Sleep(time.Until(began.Add(time.Duration(i) * gap)))
			wg.Go(func() {
				n := jobs.NewJob{Type: "echo", Payload: []byte(`{}`), Priority: 5, MaxAttempts: 3}
				if _, _, err := store.Create(ctx, n, ""); err != nil {
					mu.Lock()
					failed = err
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		submitted := time.Since(began)
		var done int
		for deadline := time.Now().Add(time.Minute); done < total && time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			if err := conn.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE status = 'succeeded'").Scan(&done); err != nil {
				break
			}
		}
		e2e, err := percentiles(ctx, conn, "completed_at - created_at")
		killChildren(procs)
		if err := errors.Join(failed, err); err != nil {
			return err
		}
		fmt.Printf("%d x %d workers, %d jobs offered at %d/s (achieved %.0f/s), %d succeeded: end-to-end ms p50/p95/p99 = %s\n",
			c.processes, c.slots, total, rate, float64(total)/submitted.Seconds(), done, e2e)
	}
	return nil
}

// runSubmit posts jobs over HTTP from concurrent clients. Every key is sent
// twice at once, which must still create one job.
func runSubmit(ctx context.Context, conn *pgx.Conn, dbURL string, count int) error {
	store, err := openStore(ctx, dbURL, 9)
	if err != nil {
		return err
	}
	defer store.Close()
	handler := api.New(api.Options{Store: store, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxBodyBytes: 1 << 16, RequestTimeout: 30 * time.Second, ReadinessTimeout: time.Second, MaxQueueDepth: 10_000_000})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()
	url := "http://" + ln.Addr().String() + "/api/v1/jobs"

	for _, clients := range []int{1, 8, 32} {
		if _, err := conn.Exec(ctx, "TRUNCATE jobs CASCADE"); err != nil {
			return err
		}
		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: clients}}
		var mu sync.Mutex
		var latencies []time.Duration
		statuses := map[int]int{}
		var next int
		var wg sync.WaitGroup
		began := time.Now()
		for range clients {
			wg.Go(func() {
				for {
					mu.Lock()
					i := next
					next++
					mu.Unlock()
					if i >= 2*count {
						return
					}
					req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader([]byte(`{"type":"echo","payload":{}}`)))
					if err != nil {
						return
					}
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Idempotency-Key", "bench-"+strconv.Itoa(i/2))
					t := time.Now()
					res, err := client.Do(req)
					code := 0
					if err == nil {
						_, _ = io.Copy(io.Discard, res.Body)
						_ = res.Body.Close()
						code = res.StatusCode
					}
					mu.Lock()
					latencies = append(latencies, time.Since(t))
					statuses[code]++
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		elapsed := time.Since(began)
		var rows int
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM jobs").Scan(&rows); err != nil {
			return err
		}
		fmt.Printf("%2d clients: %d requests, %.0f req/s, %s; 201=%d 200=%d rows=%d\n",
			clients, 2*count, float64(2*count)/elapsed.Seconds(), summary(latencies), statuses[201], statuses[200], rows)
		if rows != count || statuses[201] != count || statuses[200] != count {
			return fmt.Errorf("duplicate submissions were not collapsed: %v", statuses)
		}
	}
	return nil
}
