package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func run(t *testing.T, ctx context.Context, name, payload string) (string, error) {
	t.Helper()
	h, ok := Builtin(time.Second).Lookup(name)
	if !ok {
		t.Fatalf("no handler %q", name)
	}
	out, err := h(ctx, json.RawMessage(payload))
	return string(out), err
}

func TestBuiltins(t *testing.T) {
	ctx := context.Background()
	if out, err := run(t, ctx, "echo", `{"a":1}`); err != nil || out != `{"a":1}` {
		t.Errorf("echo: %s %v", out, err)
	}
	if out, err := run(t, ctx, "sleep", `{"duration_ms":1}`); err != nil || out != `{"slept_ms":1}` {
		t.Errorf("sleep: %s %v", out, err)
	}
	first := sha256.Sum256([]byte("abc"))
	second := sha256.Sum256(first[:])
	out, err := run(t, ctx, "compute", `{"data":"abc","iterations":2}`)
	if err != nil || !strings.Contains(out, hex.EncodeToString(second[:])) {
		t.Errorf("compute: %s %v", out, err)
	}
	var safe *Error
	if _, err := run(t, ctx, "fail", `{}`); !errors.As(err, &safe) {
		t.Errorf("fail: %v", err)
	}
	if got := Builtin(time.Second).Types(); !slices.Equal(got, []string{"compute", "echo", "fail", "sleep"}) {
		t.Errorf("types: %v", got)
	}
}

func TestInvalidPayloads(t *testing.T) {
	for _, tc := range [][2]string{
		{"sleep", `{}`}, {"sleep", `{"duration_ms":-1}`}, {"sleep", `{"duration_ms":1001}`},
		{"sleep", `{"duration_ms":"secret-value"}`}, {"sleep", `{"duration_ms":1,"x":1}`},
		{"compute", `{}`}, {"compute", `{"data":"a","iterations":0}`},
		{"compute", `{"data":"a","iterations":1000001}`},
		{"compute", `{"data":"` + strings.Repeat("a", maxComputeData+1) + `"}`},
	} {
		_, err := run(t, context.Background(), tc[0], tc[1])
		var safe *Error
		if !errors.As(err, &safe) {
			t.Errorf("%s %.60s: got %v", tc[0], tc[1], err)
			continue
		}
		if strings.Contains(safe.Message, "secret-value") {
			t.Error("message quotes the payload")
		}
	}
}

func TestCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range [][2]string{{"sleep", `{"duration_ms":1000}`}, {"compute", `{"data":"a","iterations":1000000}`}} {
		if _, err := run(t, ctx, tc[0], tc[1]); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: got %v", tc[0], err)
		}
	}
}

func TestDuplicateRegistrationPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("no panic")
		}
	}()
	r := Builtin(time.Second)
	r.Register("echo", Echo)
}
