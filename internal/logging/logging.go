// Package logging configures structured logging.
package logging

import (
	"io"
	"log/slog"
)

// New returns a JSON logger. Job payloads are never passed to it.
func New(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}
