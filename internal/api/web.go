package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

const maxDemoJobs = 200

// authorize requires the bearer token, when one is configured, on the API and
// metrics. Health checks and the static dashboard stay open.
func (s *server) authorize(next http.Handler) http.Handler {
	if s.APIToken == "" {
		return next
	}
	want := sha256.Sum256([]byte(s.APIToken))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/metrics" {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			got := sha256.Sum256([]byte(token))
			if !ok || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeError(w, http.StatusUnauthorized, "unauthorized", "a valid API token is required", nil)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// crossOrigin refuses state-changing requests that a browser sends from another
// site. Clients that are not browsers are unaffected.
func crossOrigin(next http.Handler) http.Handler {
	p := http.NewCrossOriginProtection()
	p.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusForbidden, "cross_origin", "cross-origin request refused", nil)
	}))
	return p.Handler(next)
}

// root serves the dashboard files and answers everything else with 404.
func (s *server) root() http.HandlerFunc {
	var files http.Handler
	if s.Dashboard != nil {
		files = http.FileServerFS(s.Dashboard)
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if files != nil && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			name := strings.TrimPrefix(r.URL.Path, "/")
			if name == "" {
				name = "index.html"
			}
			// Only regular files: no directory listings, no redirects.
			if info, err := fs.Stat(s.Dashboard, name); err == nil && info.Mode().IsRegular() && r.URL.Path != "/index.html" {
				w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")
				w.Header().Set("X-Content-Type-Options", "nosniff")
				w.Header().Set("Referrer-Policy", "no-referrer")
				files.ServeHTTP(w, r)
				return
			}
		}
		writeError(w, http.StatusNotFound, "not_found", "resource not found", nil)
	}
}

func (s *server) info(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"demo_enabled": s.DemoEnabled})
}

// demo submits a bounded synthetic workload that exercises success, retries and
// failures. The jobs are ordinary jobs run by the ordinary handlers.
func (s *server) demo(w http.ResponseWriter, r *http.Request) {
	if !s.DemoEnabled {
		writeError(w, http.StatusNotFound, "not_found", "resource not found", nil)
		return
	}
	count := 40
	if v := r.URL.Query().Get("count"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxDemoJobs {
			writeError(w, http.StatusBadRequest, "invalid_query", "count must be between 1 and 200", nil)
			return
		}
		count = n
	}
	created := 0
	for range count {
		if !s.admit(w, r, "") {
			return
		}
		n, err := jobs.ParseNewJob(demoJob())
		if err == nil {
			_, _, err = s.Store.Create(r.Context(), n, "")
		}
		if err != nil {
			s.fail(w, r, err)
			return
		}
		s.metrics.submitted.Add(1)
		created++
	}
	writeJSON(w, http.StatusCreated, map[string]int{"created": created})
}

// demoJob builds one synthetic submission.
func demoJob() []byte {
	body := map[string]any{"priority": rand.IntN(10), "max_attempts": 3}
	switch p := rand.IntN(100); {
	case p < 55:
		body["type"], body["payload"] = "sleep", map[string]any{"duration_ms": 100 + rand.IntN(1900)}
	case p < 70:
		body["type"], body["payload"] = "compute", map[string]any{"data": "demo", "iterations": 1000 + rand.IntN(50000)}
	case p < 80:
		body["type"], body["payload"] = "echo", map[string]any{"demo": true}
	case p < 90: // succeeds after a retry
		body["type"], body["payload"] = "fail", map[string]any{"succeed_on_attempt": 2}
	case p < 95: // exhausts its attempts and is dead-lettered
		body["type"], body["payload"] = "fail", map[string]any{"transient": true}
		body["max_attempts"] = 2
	case p < 98: // fails permanently
		body["type"], body["payload"] = "fail", map[string]any{}
	default: // scheduled a little ahead
		body["type"], body["payload"] = "echo", map[string]any{"demo": "scheduled"}
		body["scheduled_at"] = time.Now().Add(30 * time.Second).UTC().Format(time.RFC3339)
	}
	b, err := json.Marshal(body)
	if err != nil {
		panic(fmt.Sprintf("demo job: %v", err))
	}
	return b
}
