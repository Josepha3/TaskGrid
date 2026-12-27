package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadWorker(t *testing.T) {
	c, err := LoadWorker(env(map[string]string{"DATABASE_URL": dsn}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Concurrency != 4 || c.PollInterval != 500*time.Millisecond || c.JobTimeout != 30*time.Second ||
		c.ShutdownTimeout != 20*time.Second || c.DBMaxConns != 5 {
		t.Errorf("unexpected defaults: %+v", c)
	}
	for key, value := range map[string]string{
		"WORKER_CONCURRENCY": "0", "WORKER_POLL_INTERVAL": "0s", "WORKER_JOB_TIMEOUT": "forever",
		"WORKER_SHUTDOWN_TIMEOUT": "-1s", "WORKER_MAX_SLEEP": "2h", "DB_MAX_CONNS": "x",
		"LOG_LEVEL": "loud", "DATABASE_URL": "mysql://u:supersecret@h/db",
	} {
		m := map[string]string{"DATABASE_URL": dsn}
		m[key] = value
		_, err := LoadWorker(env(m))
		if err == nil || !strings.Contains(err.Error(), key) || strings.Contains(err.Error(), "supersecret") {
			t.Errorf("%s=%s: %v", key, value, err)
		}
	}
}
