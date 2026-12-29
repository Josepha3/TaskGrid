package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"time"
)

// Worker is the validated configuration of a worker process.
type Worker struct {
	DatabaseURL      string
	LogLevel         slog.Level
	Concurrency      int
	PollInterval     time.Duration
	JobTimeout       time.Duration
	ShutdownTimeout  time.Duration
	MaxSleep         time.Duration
	RetryBaseDelay   time.Duration
	RetryMaxDelay    time.Duration
	Lease            time.Duration
	FairnessEvery    int
	MetricsAddr      string // empty disables the metrics server
	DBMaxConns       int32
	DBConnectTimeout time.Duration
}

// LoadWorker reads worker configuration and reports every problem at once.
func LoadWorker(getenv func(string) string) (Worker, error) {
	var errs []error
	fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	dur := func(key string, def, lo, hi time.Duration) time.Duration {
		v := getenv(key)
		if v == "" {
			return def
		}
		d, err := time.ParseDuration(v)
		if err != nil || d < lo || d > hi {
			fail("%s must be a duration between %s and %s", key, lo, hi)
		}
		return d
	}
	num := func(key string, def, lo, hi int) int {
		v := getenv(key)
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < lo || n > hi {
			fail("%s must be an integer between %d and %d", key, lo, hi)
		}
		return n
	}

	c := Worker{
		DatabaseURL:      getenv("DATABASE_URL"),
		MetricsAddr:      getenv("WORKER_METRICS_ADDR"),
		Concurrency:      num("WORKER_CONCURRENCY", 4, 1, 256),
		PollInterval:     dur("WORKER_POLL_INTERVAL", 500*time.Millisecond, 10*time.Millisecond, time.Minute),
		JobTimeout:       dur("WORKER_JOB_TIMEOUT", 30*time.Second, 100*time.Millisecond, time.Hour),
		ShutdownTimeout:  dur("WORKER_SHUTDOWN_TIMEOUT", 20*time.Second, 100*time.Millisecond, 10*time.Minute),
		MaxSleep:         dur("WORKER_MAX_SLEEP", 30*time.Second, time.Millisecond, time.Hour),
		RetryBaseDelay:   dur("WORKER_RETRY_BASE_DELAY", time.Second, 10*time.Millisecond, time.Hour),
		RetryMaxDelay:    dur("WORKER_RETRY_MAX_DELAY", 5*time.Minute, 10*time.Millisecond, 24*time.Hour),
		Lease:            dur("WORKER_LEASE_DURATION", 30*time.Second, time.Second, time.Hour),
		FairnessEvery:    num("WORKER_FAIRNESS_INTERVAL", 10, 0, 1000000),
		DBConnectTimeout: dur("DB_CONNECT_TIMEOUT", 3*time.Second, 100*time.Millisecond, time.Minute),
	}
	// Database calls are short, so slots can share a modest pool.
	c.DBMaxConns = int32(num("DB_MAX_CONNS", max(1, min(c.Concurrency+1, 10)), 1, 500))

	if c.RetryMaxDelay < c.RetryBaseDelay {
		fail("WORKER_RETRY_MAX_DELAY must not be below WORKER_RETRY_BASE_DELAY")
	}

	if c.MetricsAddr != "" {
		if _, _, err := net.SplitHostPort(c.MetricsAddr); err != nil {
			fail("WORKER_METRICS_ADDR must be host:port")
		}
	}

	level := getenv("LOG_LEVEL")
	if level != "" && c.LogLevel.UnmarshalText([]byte(level)) != nil {
		fail("LOG_LEVEL must be debug, info, warn or error")
	}
	if u, err := url.Parse(c.DatabaseURL); c.DatabaseURL == "" {
		fail("DATABASE_URL is required")
	} else if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		fail("DATABASE_URL must be a postgres:// URL with a host")
	}
	return c, errors.Join(errs...)
}
