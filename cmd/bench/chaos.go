package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Josepha3/TaskGrid/internal/handlers"
)

const chaosLease = 3 * time.Second

// recordingHandlers adds a "record" type that stores each execution in the
// database, so that executions survive the death of the process that ran them.
func recordingHandlers(ctx context.Context, r *handlers.Registry) (func(), error) {
	pool, err := pgxpool.New(ctx, os.Getenv("BENCH_DATABASE_URL"))
	if err != nil {
		return nil, err
	}
	sleep := handlers.Sleep(time.Minute)
	r.Register("record", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		info := handlers.Info(ctx)
		if _, err := pool.Exec(ctx, "INSERT INTO bench_executions (job_id, attempt) VALUES ($1, $2)", info.JobID, info.Attempt); err != nil {
			return nil, &handlers.Error{Message: "could not record", Retryable: true}
		}
		return sleep(ctx, payload)
	})
	return pool.Close, nil
}

// proxy forwards TCP to the database and can cut it off.
type proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  []net.Conn
}

func (p *proxy) serve() {
	for {
		in, err := p.ln.Accept()
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", p.target)
		p.mu.Lock()
		if err != nil || p.down {
			p.mu.Unlock()
			_ = in.Close()
			if out != nil {
				_ = out.Close()
			}
			continue
		}
		p.conns = append(p.conns, in, out)
		p.mu.Unlock()
		pipe := func(dst, src net.Conn) {
			_, _ = io.Copy(dst, src)
			_ = dst.Close()
		}
		go pipe(in, out)
		go pipe(out, in)
	}
}

func (p *proxy) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
	if down {
		for _, c := range p.conns {
			_ = c.Close()
		}
		p.conns = nil
	}
}

// runChaos checks the delivery guarantee under faults: every job reaches a
// final state, and re-executions are counted rather than assumed away.
func runChaos(ctx context.Context, conn *pgx.Conn, dbURL string, count int) error {
	if count < 100 || count > 100000 {
		return errors.New("chaos needs -jobs between 100 and 100000")
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE bench_executions (job_id uuid NOT NULL, attempt int NOT NULL,
		at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	fmt.Printf("%d jobs per fault, 3 worker processes x 8 slots, 20 ms jobs, lease %s\n\n", count, chaosLease)

	u, err := url.Parse(dbURL)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()
	p := &proxy{ln: ln, target: u.Host}
	go p.serve()
	u.Host = ln.Addr().String()
	workerURL := u.String()

	// run seeds jobs, starts workers, applies fault once a quarter are done and
	// waits for every job to reach a final state.
	run := func(name, insert string, fault func([]process) error) error {
		if _, err := conn.Exec(ctx, "TRUNCATE jobs, bench_executions CASCADE"); err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, insert, count); err != nil {
			return err
		}
		procs, err := startChildren(ctx, workerURL, config{processes: 3, slots: 8}, true)
		defer killChildren(procs)
		if err != nil {
			return err
		}
		began := time.Now()
		if err := goChildren(procs); err != nil {
			return err
		}
		remaining := func() (n int, err error) {
			err = conn.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE status IN ('queued','running','retrying')").Scan(&n)
			return n, err
		}
		var faultAt time.Time
		for {
			n, err := remaining()
			if err != nil {
				return err
			}
			if fault != nil && faultAt.IsZero() && n <= count*3/4 {
				faultAt = time.Now()
				if err := fault(procs); err != nil {
					return err
				}
			}
			if n == 0 {
				break
			}
			if time.Since(began) > 5*time.Minute {
				return fmt.Errorf("%s: %d jobs never finished", name, n)
			}
			time.Sleep(20 * time.Millisecond)
		}
		var succeeded, failed, dead, executions, repeated, expired, history int
		var maxRecovery float64
		err = conn.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE status = 'succeeded'),
			count(*) FILTER (WHERE status = 'failed'),
			count(*) FILTER (WHERE status = 'dead_lettered'),
			(SELECT count(*) FROM bench_executions),
			(SELECT count(*) FROM (SELECT job_id FROM bench_executions GROUP BY job_id HAVING count(*) > 1) r),
			(SELECT count(*) FROM job_failures WHERE kind = 'lease_expired'),
			(SELECT count(*) FROM job_failures),
			COALESCE((SELECT EXTRACT(EPOCH FROM max(failed_at) - $1)::float8 FROM job_failures WHERE kind = 'lease_expired'), 0)
			FROM jobs`, faultAt).Scan(&succeeded, &failed, &dead, &executions, &repeated, &expired, &history, &maxRecovery)
		if err != nil {
			return err
		}
		fmt.Printf("%s\n  finished in %.1fs: succeeded=%d failed=%d dead_lettered=%d lost=%d\n",
			name, time.Since(began).Seconds(), succeeded, failed, dead, count-succeeded-failed-dead)
		if executions > 0 {
			fmt.Printf("  executions=%d, jobs executed more than once=%d\n", executions, repeated)
		}
		fmt.Printf("  failure records=%d, expired leases recovered=%d", history, expired)
		if expired > 0 {
			fmt.Printf(" (last one %.1fs after the fault)", maxRecovery)
		}
		fmt.Print("\n\n")
		if succeeded+failed+dead != count {
			return fmt.Errorf("%s: jobs lost", name)
		}
		return nil
	}

	record := `INSERT INTO jobs (type, payload, max_attempts)
		SELECT 'record', '{"duration_ms":20}', 5 FROM generate_series(1, $1::int)`
	if err := run("no fault (control)", record, nil); err != nil {
		return err
	}
	if err := run("one of three workers killed with SIGKILL", record, func(procs []process) error {
		err := procs[0].cmd.Process.Kill()
		_ = procs[0].cmd.Wait()
		return err
	}); err != nil {
		return err
	}
	if err := run("database unreachable for 5s", record, func([]process) error {
		p.setDown(true)
		time.AfterFunc(5*time.Second, func() { p.setDown(false) })
		return nil
	}); err != nil {
		return err
	}
	// A quarter each: succeed at once, succeed on the second attempt, fail
	// permanently, and fail until dead-lettered after three attempts.
	return run("retry and dead-letter mix (expect 1/2 succeeded, 1/4 failed, 1/4 dead-lettered)",
		`INSERT INTO jobs (type, payload, max_attempts)
		SELECT CASE i % 4 WHEN 0 THEN 'echo' ELSE 'fail' END,
			CASE i % 4 WHEN 1 THEN '{"succeed_on_attempt":2}'::jsonb WHEN 3 THEN '{"transient":true}' ELSE '{}' END, 3
		FROM generate_series(1, $1::int) i`, nil)
}
