// Package api exposes the HTTP interface. It keeps no state between requests.
package api

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// Store is the persistence the API needs.
type Store interface {
	Create(ctx context.Context, n jobs.NewJob, key string) (jobs.Job, bool, error)
	Get(ctx context.Context, id string) (jobs.Job, error)
	List(ctx context.Context, f jobs.ListFilter) ([]jobs.Job, *jobs.Cursor, error)
	Cancel(ctx context.Context, id string) (jobs.Job, error)
	Requeue(ctx context.Context, id string) (jobs.Job, error)
	RequeueDeadLetters(ctx context.Context, jobType string, limit int) (int64, error)
	Failures(ctx context.Context, id string) ([]jobs.Failure, error)
	Ready(ctx context.Context) error
	Stats(ctx context.Context) (jobs.Stats, error)
	Workers(ctx context.Context) ([]jobs.WorkerInfo, error)
	QueueDepth(ctx context.Context, limit int) (int, error)
	HasKey(ctx context.Context, key string) (bool, error)
}

// Options configures the handler. RedisPing may be nil.
type Options struct {
	Store            Store
	RedisPing        func(context.Context) error
	Logger           *slog.Logger
	MaxBodyBytes     int64
	RequestTimeout   time.Duration
	ReadinessTimeout time.Duration
	// MaxQueueDepth rejects submissions when this many jobs wait; 0 is no limit.
	MaxQueueDepth int
	// SubmitRate limits submissions per second for this process; 0 is no limit.
	SubmitRate, SubmitBurst int
	// APIToken, if set, is required as a bearer token on /api/ and /metrics.
	APIToken    string
	DemoEnabled bool
	// Dashboard holds the built web UI; nil serves none.
	Dashboard fs.FS
}

type server struct {
	Options
	limiter *rateLimiter
	queue   *capacity
	metrics *apiMetrics
	stats   *statsCache
}

// New returns the HTTP handler.
func New(o Options) http.Handler {
	s := &server{Options: o, limiter: newRateLimiter(o.SubmitRate, o.SubmitBurst),
		metrics: newAPIMetrics(), stats: &statsCache{load: o.Store.Stats}}
	if o.MaxQueueDepth > 0 {
		s.queue = &capacity{limit: o.MaxQueueDepth, count: o.Store.QueueDepth}
	}
	mux := http.NewServeMux()

	// The method-less fallbacks turn the mux's plain-text 405 into JSON.
	route := func(path string, methods map[string]http.HandlerFunc, allow string) {
		for m, h := range methods {
			mux.HandleFunc(m+" "+path, h)
		}
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Allow", allow)
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed", nil)
		})
	}
	route("/api/v1/jobs", map[string]http.HandlerFunc{"POST": s.create, "GET": s.list}, "GET, HEAD, POST")
	route("/api/v1/jobs/{id}", map[string]http.HandlerFunc{"GET": s.get}, "GET, HEAD")
	route("/api/v1/jobs/{id}/cancel", map[string]http.HandlerFunc{"POST": s.cancel}, "POST")
	route("/api/v1/jobs/{id}/retry", map[string]http.HandlerFunc{"POST": s.retry}, "POST")
	route("/api/v1/jobs/{id}/failures", map[string]http.HandlerFunc{"GET": s.failures}, "GET, HEAD")
	route("/api/v1/dead-letters/retry", map[string]http.HandlerFunc{"POST": s.retryDeadLetters}, "POST")
	route("/api/v1/workers", map[string]http.HandlerFunc{"GET": s.workers}, "GET, HEAD")
	route("/api/v1/stats", map[string]http.HandlerFunc{"GET": s.statsHandler}, "GET, HEAD")
	route("/metrics", map[string]http.HandlerFunc{"GET": s.metrics.registry.Handler(s.refresh)}, "GET, HEAD")
	route("/api/v1/info", map[string]http.HandlerFunc{"GET": s.info}, "GET, HEAD")
	route("/api/v1/demo", map[string]http.HandlerFunc{"POST": s.demo}, "POST")
	route("/health/live", map[string]http.HandlerFunc{"GET": s.live}, "GET, HEAD")
	route("/health/ready", map[string]http.HandlerFunc{"GET": s.ready}, "GET, HEAD")
	mux.HandleFunc("/", s.root())
	return s.middleware(crossOrigin(s.authorize(mux)))
}

func (s *server) create(w http.ResponseWriter, r *http.Request) {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json", nil)
		return
	}
	var key string
	if values := r.Header.Values("Idempotency-Key"); len(values) > 0 {
		if len(values) != 1 || !jobs.ValidIdempotencyKey(values[0]) {
			writeError(w, http.StatusBadRequest, "invalid_idempotency_key",
				"Idempotency-Key must be a single header of 1-255 printable ASCII characters", nil)
			return
		}
		key = values[0]
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body is too large", nil)
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_body", "could not read request body", nil)
		return
	}
	n, err := jobs.ParseNewJob(body)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !s.admit(w, r, key) {
		return
	}
	job, created, err := s.Store.Create(r.Context(), n, key)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/jobs/"+job.ID)
	status := http.StatusCreated
	if created {
		s.metrics.submitted.Add(1)
	}
	if !created {
		status = http.StatusOK
		w.Header().Set("Idempotency-Replayed", "true")
	}
	writeJSON(w, status, job)
}

// admit applies backpressure. A repeat of an accepted submission adds no work,
// so it is let through even when the queue is full.
func (s *server) admit(w http.ResponseWriter, r *http.Request, key string) bool {
	if s.limiter != nil {
		if ok, wait := s.limiter.allow(time.Now()); !ok {
			w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
			s.metrics.rejected.Add(1, "rate_limited")
			writeError(w, http.StatusTooManyRequests, "rate_limited", "submission rate limit exceeded", nil)
			return false
		}
	}
	if s.queue == nil {
		return true
	}
	ok, err := s.queue.reserve(r.Context())
	if err == nil && !ok && key != "" {
		ok, err = s.Store.HasKey(r.Context(), key)
	}
	if err != nil {
		s.fail(w, r, err)
		return false
	}
	if !ok {
		w.Header().Set("Retry-After", "5")
		s.metrics.rejected.Add(1, "queue_full")
		writeError(w, http.StatusTooManyRequests, "queue_full", "the job queue is full", nil)
	}
	return ok
}

func (s *server) get(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.Store.Get(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

type listResponse struct {
	Jobs       []jobs.Job `json:"jobs"`
	NextCursor *string    `json:"next_cursor"`
}

func (s *server) list(w http.ResponseWriter, r *http.Request) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_query", "malformed query string", nil)
		return
	}
	f, err := jobs.ParseListFilter(q)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	items, next, err := s.Store.List(r.Context(), f)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resp := listResponse{Jobs: items}
	if resp.Jobs == nil {
		resp.Jobs = []jobs.Job{}
	}
	if next != nil {
		c := next.Encode()
		resp.NextCursor = &c
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *server) cancel(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.Store.Cancel(r.Context(), id)
	if errors.Is(err, jobs.ErrNotCancellable) {
		writeError(w, http.StatusConflict, "job_not_cancellable",
			"only queued or retrying jobs can be cancelled; current status is "+string(job.Status), nil)
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) retry(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.Store.Requeue(r.Context(), id)
	if errors.Is(err, jobs.ErrNotRetryable) {
		writeError(w, http.StatusConflict, "job_not_retryable",
			"only failed or dead_lettered jobs can be retried; current status is "+string(job.Status), nil)
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) failures(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	items, err := s.Store.Failures(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if items == nil {
		items = []jobs.Failure{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"failures": items})
}

// retryDeadLetters requeues a bounded batch, optionally of one type.
func (s *server) retryDeadLetters(w http.ResponseWriter, r *http.Request) {
	jobType := r.URL.Query().Get("type")
	if jobType != "" && !jobs.ValidType(jobType) {
		writeError(w, http.StatusBadRequest, "invalid_query", "type is not a valid job type", nil)
		return
	}
	n, err := s.Store.RequeueDeadLetters(r.Context(), jobType, 1000)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"requeued": n})
}

func (s *server) workers(w http.ResponseWriter, r *http.Request) {
	items, err := s.Store.Workers(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if items == nil {
		items = []jobs.WorkerInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": items})
}

func pathID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.PathValue("id")
	if !jobs.ValidID(id) {
		writeError(w, http.StatusBadRequest, "invalid_job_id", "job id must be a UUID", nil)
		return "", false
	}
	return id, true
}

func (s *server) live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type readiness struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}

// ready fails only for PostgreSQL. Redis is reported for visibility but is not
// required in Phase 1.
func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	resp := readiness{Status: "ok", Checks: map[string]string{"postgres": "ok"}}
	status := http.StatusOK

	redisResult := make(chan string, 1)
	if s.RedisPing != nil {
		go func() {
			ctx, cancel := context.WithTimeout(r.Context(), s.ReadinessTimeout)
			defer cancel()
			if s.RedisPing(ctx) != nil {
				redisResult <- "unavailable (not required)"
				return
			}
			redisResult <- "ok"
		}()
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.ReadinessTimeout)
	defer cancel()
	if err := s.Store.Ready(ctx); err != nil {
		s.Logger.Warn("readiness check failed", "dependency", "postgres", "error", err)
		resp.Status, resp.Checks["postgres"] = "unavailable", "unavailable"
		status = http.StatusServiceUnavailable
	}
	if s.RedisPing != nil {
		resp.Checks["redis"] = <-redisResult
	}
	writeJSON(w, status, resp)
}
