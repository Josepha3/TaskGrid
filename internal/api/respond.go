package api

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Details []jobs.FieldError `json:"details,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		status = http.StatusInternalServerError
		b = []byte(`{"error":{"code":"internal_error","message":"internal server error"}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n')) // a failed write means the client has gone
}

func writeError(w http.ResponseWriter, status int, code, message string, details []jobs.FieldError) {
	writeJSON(w, status, errorBody{errorDetail{code, message, details}})
}

// fail maps domain errors to responses. Internal detail is logged, never sent.
func (s *server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var ve *jobs.ValidationError
	switch {
	case errors.As(err, &ve):
		writeError(w, http.StatusBadRequest, "validation_failed", "request validation failed", ve.Fields)
	case errors.Is(err, jobs.ErrMalformedJSON):
		writeError(w, http.StatusBadRequest, "malformed_json", err.Error(), nil)
	case errors.Is(err, jobs.ErrInvalidData):
		writeError(w, http.StatusBadRequest, "invalid_data", "the request contains a value that cannot be stored", nil)
	case errors.Is(err, jobs.ErrNotFound):
		writeError(w, http.StatusNotFound, "job_not_found", "job not found", nil)
	case errors.Is(err, jobs.ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, "idempotency_conflict", err.Error(), nil)
	case errors.Is(err, jobs.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		s.Logger.Error("database unavailable", "path", r.URL.Path, "error", err)
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "service_unavailable",
			"the database is unavailable; the outcome of a write may be unknown", nil)
	default:
		s.Logger.Error("request failed", "path", r.URL.Path, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal server error", nil)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the real writer.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// middleware adds a request id, a deadline, panic recovery and access logging.
func (s *server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := rand.Text()
		w.Header().Set("X-Request-ID", id)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		var routed *http.Request
		ctx, cancel := context.WithTimeout(r.Context(), s.RequestTimeout)
		defer cancel()

		defer func() {
			if p := recover(); p != nil {
				s.Logger.Error("panic", "request_id", id, "panic", p, "stack", string(debug.Stack()))
				writeError(rec, http.StatusInternalServerError, "internal_error", "internal server error", nil)
			}
			// The mux pattern, not the path, keeps label values bounded.
			route := "unmatched"
			if routed != nil && routed.Pattern != "" && s.metrics != nil {
				route = routed.Pattern
			}
			if s.metrics != nil {
				s.metrics.requests.Add(1, route, strconv.Itoa(rec.status))
				s.metrics.duration.Observe(time.Since(start).Seconds(), route)
			}
			s.Logger.Info("request", "request_id", id, "method", r.Method, "path", r.URL.Path,
				"status", rec.status, "duration_ms", time.Since(start).Milliseconds())
		}()
		routed = r.WithContext(ctx)
		next.ServeHTTP(rec, routed)
	})
}
