//go:build integration

package integration

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func (e *env) sql(query string, args ...any) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, e.dbURL)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, query, args...); err != nil {
		e.t.Fatal(err)
	}
}

// Runs the real binary twice to prove jobs survive a restart and that SIGTERM
// produces a clean exit.
func TestPersistenceAcrossRestart(t *testing.T) {
	dbURL := newSchema(t)
	bin := filepath.Join(t.TempDir(), "api")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/api").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	start := func() (stop func()) {
		cmd := exec.Command(bin)
		cmd.Env = append(os.Environ(), "DATABASE_URL="+dbURL, "HTTP_ADDR="+addr, "REDIS_ADDR=127.0.0.1:1")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		exited := make(chan error, 1)
		go func() { exited <- cmd.Wait() }()
		t.Cleanup(func() { _ = cmd.Process.Kill() })

		deadline := time.Now().Add(10 * time.Second)
		for {
			if r, err := do("GET", "http://"+addr+"/health/ready", "", nil); err == nil && r.status == 200 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("api did not become ready")
			}
			time.Sleep(50 * time.Millisecond)
		}
		return func() {
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-exited:
				if err != nil {
					t.Fatalf("unclean exit: %v", err)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("did not stop")
			}
		}
	}

	e := &env{t: t, url: "http://" + addr, dbURL: dbURL}
	stop := start()
	id := e.create(submission).ID
	stop()

	stop = start()
	defer stop()
	r := e.do("GET", "/api/v1/jobs/"+id, "", nil)
	e.expect(r, 200)
	if e.job(r).ID != id {
		t.Fatalf("job lost: %s", r.body)
	}
}
