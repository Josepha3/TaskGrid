// Package config loads and validates process configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Config is the validated configuration.
type Config struct {
	HTTPAddr         string
	DatabaseURL      string
	RedisAddr        string
	RedisPassword    string
	LogLevel         slog.Level
	MaxBodyBytes     int64
	DBMaxConns       int32
	DBConnectTimeout time.Duration
	RequestTimeout   time.Duration
	ReadinessTimeout time.Duration
	ShutdownTimeout  time.Duration
	MaxQueueDepth    int
	SubmitRate       int
	SubmitBurst      int
	APIToken         string
	DemoEnabled      bool
	DashboardDir     string
}

// Load reads configuration through getenv and reports every problem at once.
// Error messages never include secret values.
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	str := func(key, def string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return def
	}
	dur := func(key string, def time.Duration) time.Duration {
		d, err := time.ParseDuration(str(key, def.String()))
		if err != nil || d < 100*time.Millisecond || d > 5*time.Minute {
			fail("%s must be a duration between 100ms and 5m", key)
		}
		return d
	}
	num := func(key string, def, lo, hi int64) int64 {
		n, err := strconv.ParseInt(str(key, strconv.FormatInt(def, 10)), 10, 64)
		if err != nil || n < lo || n > hi {
			fail("%s must be an integer between %d and %d", key, lo, hi)
		}
		return n
	}
	addr := func(key, def string) string {
		v := str(key, def)
		_, port, err := net.SplitHostPort(v)
		if p, perr := strconv.Atoi(port); err != nil || perr != nil || p < 1 || p > 65535 {
			fail("%s must be host:port", key)
		}
		return v
	}

	c := Config{
		HTTPAddr:         addr("HTTP_ADDR", "127.0.0.1:8080"),
		DatabaseURL:      getenv("DATABASE_URL"),
		APIToken:         getenv("API_TOKEN"),
		DashboardDir:     getenv("DASHBOARD_DIR"),
		RedisAddr:        addr("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:    getenv("REDIS_PASSWORD"),
		MaxBodyBytes:     num("MAX_BODY_BYTES", 64<<10, 1<<10, 1<<20),
		DBMaxConns:       int32(num("DB_MAX_CONNS", 10, 1, 500)),
		DBConnectTimeout: dur("DB_CONNECT_TIMEOUT", 3*time.Second),
		RequestTimeout:   dur("REQUEST_TIMEOUT", 5*time.Second),
		ReadinessTimeout: dur("READINESS_TIMEOUT", 2*time.Second),
		MaxQueueDepth:    int(num("QUEUE_MAX_DEPTH", 100000, 0, 10_000_000)),
		SubmitRate:       int(num("SUBMIT_RATE_LIMIT", 0, 0, 100000)),
		SubmitBurst:      int(num("SUBMIT_BURST", 100, 1, 100000)),
		ShutdownTimeout:  dur("SHUTDOWN_TIMEOUT", 10*time.Second),
	}
	var err error
	if c.DemoEnabled, err = strconv.ParseBool(str("DEMO_ENABLED", "false")); err != nil {
		fail("DEMO_ENABLED must be true or false")
	}
	if t := c.APIToken; t != "" && (len(t) < 16 || strings.TrimSpace(t) != t) {
		fail("API_TOKEN must be at least 16 characters without surrounding spaces")
	}
	if err := c.LogLevel.UnmarshalText([]byte(str("LOG_LEVEL", "info"))); err != nil {
		fail("LOG_LEVEL must be debug, info, warn or error")
	}
	if u, err := url.Parse(c.DatabaseURL); c.DatabaseURL == "" {
		fail("DATABASE_URL is required")
	} else if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		fail("DATABASE_URL must be a postgres:// URL with a host")
	}
	return c, errors.Join(errs...)
}
