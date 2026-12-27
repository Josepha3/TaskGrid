//go:build integration

// Package integration exercises the API against a real PostgreSQL server.
// Each test creates its own schema, so tests never touch existing data.
package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/Josepha3/TaskGrid/internal/api"
	"github.com/Josepha3/TaskGrid/internal/jobs"
	"github.com/Josepha3/TaskGrid/internal/storage"
	"github.com/Josepha3/TaskGrid/migrations"
)

// newSchema returns a database URL bound to a fresh, migrated schema.
func newSchema(t *testing.T) string {
	t.Helper()
	dbURL := emptySchema(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := storage.Migrate(ctx, dbURL, migrations.FS); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return dbURL
}

// emptySchema returns a database URL bound to a fresh schema with no tables.
func emptySchema(t *testing.T) string {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("TEST_DATABASE_URL is required; run `make test-integration`")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	schema := "it_" + strings.ToLower(rand.Text()[:12])
	exec := func(ctx context.Context, sql string) error {
		conn, err := pgx.Connect(ctx, base)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(ctx) }()
		_, err = conn.Exec(ctx, sql)
		return err
	}
	if err := exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
	})

	u, err := url.Parse(base)
	if err != nil {
		t.Fatal("TEST_DATABASE_URL must be a postgres:// URL")
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

type env struct {
	t     *testing.T
	url   string
	dbURL string
}

// newEnv serves the real handler and store. An empty redisAddr skips Redis.
func newEnv(t *testing.T, dbURL, redisAddr string) *env {
	t.Helper()
	store, err := storage.Open(context.Background(), dbURL, storage.Options{
		MaxConns: 10, ConnectTimeout: time.Second, StatementTimeout: 5 * time.Second,
	}, migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)

	opts := api.Options{
		Store: store, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxBodyBytes: 4096, RequestTimeout: 3 * time.Second, ReadinessTimeout: time.Second,
	}
	if redisAddr != "" {
		rdb := redis.NewClient(&redis.Options{Addr: redisAddr, MaxRetries: -1, DialTimeout: 500 * time.Millisecond})
		t.Cleanup(func() { _ = rdb.Close() })
		opts.RedisPing = func(ctx context.Context) error { return rdb.Ping(ctx).Err() }
	}
	srv := httptest.NewServer(api.New(opts))
	t.Cleanup(srv.Close)
	return &env{t: t, url: srv.URL, dbURL: dbURL}
}

type response struct {
	status int
	header http.Header
	body   []byte
}

// do is safe to call from any goroutine.
func do(method, target, body string, headers map[string]string) (response, error) {
	req, err := http.NewRequest(method, target, strings.NewReader(body))
	if err != nil {
		return response{}, err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := http.Client{Timeout: 15 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return response{}, err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	return response{res.StatusCode, res.Header, b}, err
}

func (e *env) do(method, path, body string, headers map[string]string) response {
	e.t.Helper()
	r, err := do(method, e.url+path, body, headers)
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

func (e *env) expect(r response, status int) {
	e.t.Helper()
	if r.status != status {
		e.t.Fatalf("status %d, want %d: %s", r.status, status, r.body)
	}
}

func (e *env) job(r response) jobs.Job {
	e.t.Helper()
	var j jobs.Job
	if err := json.Unmarshal(r.body, &j); err != nil || j.ID == "" {
		e.t.Fatalf("not a job: %s", r.body)
	}
	return j
}

func (e *env) create(body string) jobs.Job {
	e.t.Helper()
	r := e.do("POST", "/api/v1/jobs", body, nil)
	e.expect(r, 201)
	return e.job(r)
}

func (e *env) count() int {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, e.dbURL)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var n int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM jobs").Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// proxy is a TCP relay that can be cut to simulate a database outage.
type proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  []net.Conn
}

func newProxy(t *testing.T, dbURL string) (*proxy, string) {
	t.Helper()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal("bad database URL")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	target := u.Host
	if u.Port() == "" {
		target = net.JoinHostPort(u.Hostname(), "5432")
	}
	p := &proxy{ln: ln, target: target}
	go p.run()
	t.Cleanup(func() { _ = ln.Close(); p.setDown(true) })
	u.Host = ln.Addr().String()
	return p, u.String()
}

func (p *proxy) run() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.down {
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		p.conns = append(p.conns, client, server)
		p.mu.Unlock()
		go func() { _, _ = io.Copy(server, client); _ = server.Close() }()
		go func() { _, _ = io.Copy(client, server); _ = client.Close() }()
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
