package config

import (
	"strings"
	"testing"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

const dsn = "postgres://u:supersecret@localhost:5432/db"

func TestLoadDefaults(t *testing.T) {
	c, err := Load(env(map[string]string{"DATABASE_URL": dsn}))
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != "127.0.0.1:8080" || c.MaxBodyBytes != 65536 || c.DBMaxConns != 10 {
		t.Errorf("unexpected defaults: %+v", c)
	}
}

func TestLoadInvalid(t *testing.T) {
	cases := map[string]string{
		"HTTP_ADDR": "nonsense", "REDIS_ADDR": "host:99999", "LOG_LEVEL": "loud",
		"MAX_BODY_BYTES": "10", "DB_MAX_CONNS": "0", "REQUEST_TIMEOUT": "0s",
		"SHUTDOWN_TIMEOUT": "1h", "DB_CONNECT_TIMEOUT": "soon", "DATABASE_URL": "mysql://u:supersecret@h/db",
	}
	for key, value := range cases {
		m := map[string]string{"DATABASE_URL": dsn}
		m[key] = value
		_, err := Load(env(m))
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=%s: got %v", key, value, err)
		}
		if err != nil && strings.Contains(err.Error(), "supersecret") {
			t.Errorf("%s: error leaks a secret: %v", key, err)
		}
	}
	if _, err := Load(env(nil)); err == nil {
		t.Error("missing DATABASE_URL accepted")
	}
}
