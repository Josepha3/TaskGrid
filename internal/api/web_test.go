package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

func webHandler(o Options) http.Handler {
	o.Store, o.Logger = fakeStore{}, slog.New(slog.NewTextHandler(io.Discard, nil))
	o.MaxBodyBytes, o.RequestTimeout = 1<<16, time.Second
	return New(o)
}

func send(h http.Handler, method, path string, headers ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestToken(t *testing.T) {
	const token = "0123456789abcdef"
	h := webHandler(Options{APIToken: token})
	for _, path := range []string{"/api/v1/workers", "/metrics", "/api/v1/nothing"} {
		for _, auth := range []string{"", "Bearer wrong", token} {
			if w := send(h, "GET", path, "Authorization", auth); w.Code != 401 {
				t.Errorf("%s with %q: %d", path, auth, w.Code)
			}
		}
	}
	if w := send(h, "GET", "/api/v1/workers", "Authorization", "Bearer "+token); w.Code != 200 {
		t.Errorf("valid token: %d", w.Code)
	}
	if w := send(h, "GET", "/health/live"); w.Code != 200 {
		t.Errorf("health: %d", w.Code)
	}
}

func TestCrossOriginRefused(t *testing.T) {
	h := webHandler(Options{DemoEnabled: true})
	path := "/api/v1/jobs/" + "00000000-0000-4000-8000-000000000000" + "/cancel"
	if w := send(h, "POST", path, "Sec-Fetch-Site", "cross-site"); w.Code != 403 {
		t.Errorf("cross-site: %d", w.Code)
	}
	if w := send(h, "POST", "/api/v1/demo", "Origin", "https://evil.test"); w.Code != 403 {
		t.Errorf("foreign origin: %d", w.Code)
	}
}

func TestDemoIsOffByDefaultAndBounded(t *testing.T) {
	if w := send(webHandler(Options{}), "POST", "/api/v1/demo"); w.Code != 404 {
		t.Errorf("disabled: %d", w.Code)
	}
	h := webHandler(Options{DemoEnabled: true})
	for _, q := range []string{"0", "201", "x"} {
		if w := send(h, "POST", "/api/v1/demo?count="+q); w.Code != 400 {
			t.Errorf("count=%s: %d", q, w.Code)
		}
	}
	for range 2000 {
		if _, err := jobs.ParseNewJob(demoJob()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDashboardFiles(t *testing.T) {
	h := webHandler(Options{Dashboard: fstest.MapFS{
		"index.html":    {Data: []byte("<title>x</title>")},
		"assets/app.js": {Data: []byte("1")},
	}})
	w := send(h, "GET", "/")
	if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Security-Policy"), "default-src 'self'") {
		t.Errorf("index: %d %v", w.Code, w.Header())
	}
	if w := send(h, "GET", "/assets/app.js"); w.Code != 200 {
		t.Errorf("asset: %d", w.Code)
	}
	for _, p := range []string{"/assets", "/assets/", "/nope", "/../go.mod", "/index.html"} {
		if w := send(h, "GET", p); w.Code == 200 {
			t.Errorf("%s served", p)
		}
	}
}

func TestStatsLifetimeGrowsWithCost(t *testing.T) {
	for cost, want := range map[time.Duration]time.Duration{
		time.Millisecond: 2 * time.Second, 300 * time.Millisecond: 6 * time.Second,
	} {
		if got := statsLifetime(cost); got != want {
			t.Errorf("%v: %v", cost, got)
		}
	}
}

func TestStatsFailuresAreCachedAndDetached(t *testing.T) {
	calls := 0
	c := &statsCache{load: func(ctx context.Context) (jobs.Stats, error) {
		calls++
		if ctx.Err() != nil {
			t.Error("load inherited the request's cancellation")
		}
		return jobs.Stats{}, jobs.ErrUnavailable
	}}
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	for range 3 {
		if _, err := c.get(gone); !errors.Is(err, jobs.ErrUnavailable) {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Errorf("loaded %d times", calls)
	}
}
