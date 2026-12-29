package jobs

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseNewJobValid(t *testing.T) {
	n, err := ParseNewJob([]byte(`{"type":"example_task","payload":{"b":1,"a":"<x>"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if n.Priority != DefaultPriority || n.MaxAttempts != DefaultMaxAttempts {
		t.Errorf("defaults not applied: %+v", n)
	}
	if got := string(n.Payload); got != `{"a":"<x>","b":1}` {
		t.Errorf("payload not canonical: %s", got)
	}
}

func TestParseNewJobMalformed(t *testing.T) {
	for _, body := range []string{"", "{", "null", "[]", `"x"`, `{} {}`, `{}x`, "{\"type\":\"\xff\"}"} {
		if _, err := ParseNewJob([]byte(body)); !errors.Is(err, ErrMalformedJSON) {
			t.Errorf("%q: got %v, want ErrMalformedJSON", body, err)
		}
	}
}

func TestParseNewJobInvalidFields(t *testing.T) {
	deep := strings.Repeat(`{"a":`, 40) + "1" + strings.Repeat("}", 40)
	cases := map[string]struct{ body, field string }{
		"huge exponent":         {`{"type":"t","payload":{"n":1e100000}}`, "payload"},
		"tiny exponent":         {`{"type":"t","payload":{"n":[1E-309]}}`, "payload"},
		"many exponents":        {`{"type":"t","payload":{"n":[` + strings.Repeat("1e300,", 40) + `1]}}`, "payload"},
		"missing type":          {`{"payload":{}}`, "type"},
		"null type":             {`{"type":null,"payload":{}}`, "type"},
		"bad type":              {`{"type":"a b","payload":{}}`, "type"},
		"long type":             {`{"type":"` + strings.Repeat("a", 129) + `","payload":{}}`, "type"},
		"missing payload":       {`{"type":"t"}`, "payload"},
		"array payload":         {`{"type":"t","payload":[]}`, "payload"},
		"null payload":          {`{"type":"t","payload":null}`, "payload"},
		"nul in value":          {`{"type":"t","payload":{"a":"\u0000"}}`, "payload"},
		"nul in key":            {`{"type":"t","payload":{"\u0000":1}}`, "payload"},
		"too deep":              {`{"type":"t","payload":` + deep + `}`, "payload"},
		"priority high":         {`{"type":"t","payload":{},"priority":11}`, "priority"},
		"priority negative":     {`{"type":"t","payload":{},"priority":-1}`, "priority"},
		"priority float":        {`{"type":"t","payload":{},"priority":1.5}`, "priority"},
		"priority string":       {`{"type":"t","payload":{},"priority":"1"}`, "priority"},
		"priority null":         {`{"type":"t","payload":{},"priority":null}`, "priority"},
		"attempts zero":         {`{"type":"t","payload":{},"max_attempts":0}`, "max_attempts"},
		"attempts high":         {`{"type":"t","payload":{},"max_attempts":26}`, "max_attempts"},
		"unknown field":         {`{"type":"t","payload":{},"status":"running"}`, "status"},
		"wrong case is unknown": {`{"type":"t","payload":{},"Priority":1}`, "Priority"},
	}
	for name, tc := range cases {
		_, err := ParseNewJob([]byte(tc.body))
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Errorf("%s: got %v, want ValidationError", name, err)
			continue
		}
		if !slices.ContainsFunc(ve.Fields, func(f FieldError) bool { return f.Field == tc.field }) {
			t.Errorf("%s: no error for %q in %v", name, tc.field, ve.Fields)
		}
	}
}

func TestFingerprint(t *testing.T) {
	fp := func(body string) []byte {
		n, err := ParseNewJob([]byte(body))
		if err != nil {
			t.Fatalf("%s: %v", body, err)
		}
		return n.Fingerprint()
	}
	base := fp(`{"type":"t","payload":{"a":1,"b":{"c":2,"d":3}}}`)
	same := []string{
		`{ "payload": {"b":{"d":3,"c":2},"a":1}, "type":"t" }`,
		`{"type":"t","payload":{"a":1,"b":{"c":2,"d":3}},"priority":5,"max_attempts":3}`,
	}
	for _, s := range same {
		if !bytes.Equal(base, fp(s)) {
			t.Errorf("expected equal fingerprint: %s", s)
		}
	}
	different := []string{
		`{"type":"u","payload":{"a":1,"b":{"c":2,"d":3}}}`,
		`{"type":"t","payload":{"a":2,"b":{"c":2,"d":3}}}`,
		`{"type":"t","payload":{"a":1.0,"b":{"c":2,"d":3}}}`,
		`{"type":"t","payload":{"a":1,"b":{"c":2,"d":3}},"priority":6}`,
		`{"type":"t","payload":{"a":1,"b":{"c":2,"d":3}},"max_attempts":4}`,
	}
	for _, s := range different {
		if bytes.Equal(base, fp(s)) {
			t.Errorf("expected different fingerprint: %s", s)
		}
	}
	// Large integers must not collapse through float64.
	if bytes.Equal(fp(`{"type":"t","payload":{"a":9007199254740992}}`), fp(`{"type":"t","payload":{"a":9007199254740993}}`)) {
		t.Error("large integers lost precision")
	}
}

func TestTransitions(t *testing.T) {
	all := []Status{StatusQueued, StatusRunning, StatusSucceeded, StatusFailed, StatusRetrying, StatusCancelled, StatusDeadLettered}
	for _, from := range all {
		for _, to := range all {
			want := map[[2]Status]bool{
				{StatusQueued, StatusRunning}: true, {StatusQueued, StatusCancelled}: true,
				{StatusRunning, StatusSucceeded}: true, {StatusRunning, StatusFailed}: true,
				{StatusRunning, StatusRetrying}: true, {StatusRunning, StatusDeadLettered}: true,
				{StatusRetrying, StatusRunning}: true, {StatusRetrying, StatusCancelled}: true,
				{StatusFailed, StatusQueued}: true, {StatusDeadLettered, StatusQueued}: true,
			}[[2]Status{from, to}]
			if got := CanTransition(from, to); got != want {
				t.Errorf("%s -> %s = %v, want %v", from, to, got, want)
			}
		}
		if !from.Valid() {
			t.Errorf("%s should be valid", from)
		}
	}
	if Status("done").Valid() {
		t.Error("unknown status accepted")
	}
}

func TestCursorRoundTrip(t *testing.T) {
	in := Cursor{CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC), ID: "0b6f6a1e-9a0e-4c58-8a2e-0d0f3a1f2b3c"}
	out, err := DecodeCursor(in.Encode())
	if err != nil || !out.CreatedAt.Equal(in.CreatedAt) || out.ID != in.ID {
		t.Fatalf("got %+v, %v", out, err)
	}
}

func TestParseListFilter(t *testing.T) {
	f, err := ParseListFilter(url.Values{})
	if err != nil || f.Limit != DefaultPageSize || f.After != nil {
		t.Fatalf("defaults: %+v %v", f, err)
	}
	f, err = ParseListFilter(url.Values{"limit": {"100"}, "status": {"queued"}, "type": {"t"}})
	if err != nil || f.Limit != 100 || f.Status != StatusQueued || f.Type != "t" {
		t.Fatalf("values: %+v %v", f, err)
	}
	for _, q := range []string{"limit=0", "limit=101", "limit=x", "status=done", "type=a%20b",
		"cursor=!!", "cursor=aGVsbG8", "offset=1", "limit=1&limit=2"} {
		v, _ := url.ParseQuery(q)
		if _, err := ParseListFilter(v); err == nil {
			t.Errorf("%s: expected error", q)
		}
	}
}

func TestIdempotencyKeyValidation(t *testing.T) {
	for k, want := range map[string]bool{
		"a": true, "order 42": true, strings.Repeat("k", 255): true,
		"": false, strings.Repeat("k", 256): false, "é": false, "a\tb": false,
	} {
		if ValidIdempotencyKey(k) != want {
			t.Errorf("%q: want %v", k, want)
		}
	}
}

func TestScheduledAt(t *testing.T) {
	parse := func(extra string) (NewJob, error) {
		return ParseNewJob([]byte(`{"type":"t","payload":{}` + extra + `}`))
	}
	n, err := parse(`,"scheduled_at":"2030-01-02T03:04:05+02:00"`)
	if err != nil || n.ScheduledAt == nil || n.ScheduledAt.Format(time.RFC3339) != "2030-01-02T01:04:05Z" {
		t.Fatalf("%+v %v", n, err)
	}
	plain, _ := parse("")
	if plain.ScheduledAt != nil || bytes.Equal(plain.Fingerprint(), n.Fingerprint()) {
		t.Error("scheduled_at must be part of the fingerprint only when present")
	}
	for _, bad := range []string{`null`, `5`, `"tomorrow"`, `"1969-01-01T00:00:00Z"`} {
		if _, err := parse(`,"scheduled_at":` + bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

// Keys stored by Phase 1 must still match after the upgrade.
func TestFingerprintUnchangedFromPhase1(t *testing.T) {
	n, err := ParseNewJob([]byte(`{"type":"t","payload":{"a":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256([]byte("v1\x00t\x005\x003\x00{\"a\":1}"))
	if !bytes.Equal(n.Fingerprint(), want[:]) {
		t.Error("fingerprint changed")
	}
}
