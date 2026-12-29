package jobs

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Limits and defaults for submissions. The numeric ranges mirror the database
// CHECK constraints.
const (
	MinPriority        = 0
	MaxPriority        = 10
	DefaultPriority    = 5
	MinMaxAttempts     = 1
	MaxMaxAttempts     = 25
	DefaultMaxAttempts = 3
	MaxKeyLength       = 255
	maxPayloadDepth    = 32
	// jsonb writes numbers out in full, so 1e100000 (8 bytes in) would be
	// 100001 bytes on every read. These bound that amplification.
	maxExponent      = 308
	maxTotalExponent = 10000
)

var typePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

// NewJob is a validated, normalised submission.
type NewJob struct {
	Type        string
	Payload     json.RawMessage // canonical: sorted keys, no insignificant space
	Priority    int
	MaxAttempts int
	// ScheduledAt is the earliest execution time; nil means immediately.
	ScheduledAt *time.Time
	// TimeoutSeconds shortens the worker timeout for this job; nil keeps it.
	TimeoutSeconds *int
}

// ErrMalformedJSON means the body is not exactly one JSON object.
var ErrMalformedJSON = errors.New("request body must be a single valid JSON object")

// FieldError describes one invalid field.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// ValidationError lists every invalid field.
type ValidationError struct{ Fields []FieldError }

func (e *ValidationError) Error() string {
	parts := make([]string, len(e.Fields))
	for i, f := range e.Fields {
		parts[i] = f.Field + ": " + f.Message
	}
	return "validation failed: " + strings.Join(parts, "; ")
}

// ValidType reports whether s is an acceptable job type.
func ValidType(s string) bool { return typePattern.MatchString(s) }

// ParseNewJob decodes and validates a submission body. Field names are matched
// case-sensitively and unknown fields are rejected.
func ParseNewJob(body []byte) (NewJob, error) {
	var n NewJob
	if !utf8.Valid(body) {
		return n, ErrMalformedJSON
	}
	var raw map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&raw); err != nil || raw == nil {
		return n, ErrMalformedJSON
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return n, ErrMalformedJSON
	}

	var errs []FieldError
	add := func(field, msg string) { errs = append(errs, FieldError{field, msg}) }

	for name := range raw {
		switch name {
		case "type", "payload", "priority", "max_attempts", "scheduled_at", "timeout_seconds":
		default:
			add(name, "unknown field")
		}
	}

	if v, ok := raw["type"]; !ok {
		add("type", "is required")
	} else if json.Unmarshal(v, &n.Type) != nil || !ValidType(n.Type) {
		add("type", "must be 1-128 characters of letters, digits, '_', '.' or '-', starting with a letter or digit")
	}

	if v, ok := raw["payload"]; !ok {
		add("payload", "is required")
	} else if canonical, err := canonicalObject(v); err != nil {
		add("payload", err.Error())
	} else {
		n.Payload = canonical
	}

	n.Priority = intField(raw, "priority", DefaultPriority, MinPriority, MaxPriority, add)
	n.MaxAttempts = intField(raw, "max_attempts", DefaultMaxAttempts, MinMaxAttempts, MaxMaxAttempts, add)

	if _, ok := raw["timeout_seconds"]; ok {
		t := intField(raw, "timeout_seconds", 1, 1, 3600, add)
		n.TimeoutSeconds = &t
	}

	if v, ok := raw["scheduled_at"]; ok {
		var s *string
		if json.Unmarshal(v, &s) != nil || s == nil {
			add("scheduled_at", "must be an RFC 3339 timestamp")
		} else if t, err := time.Parse(time.RFC3339, *s); err != nil || t.UTC().Year() < 1970 || t.UTC().Year() > 9999 {
			add("scheduled_at", "must be an RFC 3339 timestamp between the years 1970 and 9999")
		} else {
			t = t.UTC().Truncate(time.Microsecond)
			n.ScheduledAt = &t
		}
	}

	if len(errs) > 0 {
		slices.SortFunc(errs, func(a, b FieldError) int { return strings.Compare(a.Field, b.Field) })
		return NewJob{}, &ValidationError{errs}
	}
	return n, nil
}

func intField(raw map[string]json.RawMessage, name string, def, lo, hi int, add func(string, string)) int {
	v, ok := raw[name]
	if !ok {
		return def
	}
	var p *int // pointer so that an explicit null is rejected
	if json.Unmarshal(v, &p) != nil || p == nil || *p < lo || *p > hi {
		add(name, fmt.Sprintf("must be an integer between %d and %d", lo, hi))
		return def
	}
	return *p
}

func canonicalObject(raw json.RawMessage) (json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // keep large integers and decimals exact
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, errors.New("must be a JSON object")
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("must be a JSON object")
	}
	exponents := 0
	if err := checkValue(obj, 1, &exponents); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(obj); err != nil {
		return nil, errors.New("could not be encoded")
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// checkValue rejects what PostgreSQL jsonb cannot store, absurd nesting and
// numbers that expand enormously when stored.
func checkValue(v any, depth int, exponents *int) error {
	if depth > maxPayloadDepth {
		return fmt.Errorf("must not be nested more than %d levels", maxPayloadDepth)
	}
	nul := errors.New("must not contain the NUL character")
	switch t := v.(type) {
	case json.Number:
		if i := strings.IndexAny(string(t), "eE"); i >= 0 {
			e, err := strconv.Atoi(string(t)[i+1:])
			if err != nil || e > maxExponent || e < -maxExponent {
				return fmt.Errorf("number exponents must be between -%d and %d", maxExponent, maxExponent)
			}
			*exponents += max(e, -e)
			if *exponents > maxTotalExponent {
				return errors.New("too many large number exponents")
			}
		}
	case string:
		if strings.ContainsRune(t, 0) {
			return nul
		}
	case []any:
		for _, e := range t {
			if err := checkValue(e, depth+1, exponents); err != nil {
				return err
			}
		}
	case map[string]any:
		for k, e := range t {
			if strings.ContainsRune(k, 0) {
				return nul
			}
			if err := checkValue(e, depth+1, exponents); err != nil {
				return err
			}
		}
	}
	return nil
}

// CheckResult applies the payload's storage limits to a handler result, which
// may be any JSON value. jsonb can expand or reject values that are small on
// the wire.
func CheckResult(raw json.RawMessage) error {
	if !json.Valid(raw) {
		return errors.New("is not valid JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return errors.New("is not valid JSON")
	}
	exponents := 0
	return checkValue(v, 1, &exponents)
}

// Fingerprint identifies the meaning of a request for idempotency comparison.
// Defaults are applied first, so omitting a field equals sending its default.
// The leading version tag allows the scheme to change later.
func (n NewJob) Fingerprint() []byte {
	h := sha256.New()
	// Type cannot contain NUL and Payload is canonical JSON, so the encoding
	// is unambiguous.
	_, _ = fmt.Fprintf(h, "v1\x00%s\x00%d\x00%d\x00", n.Type, n.Priority, n.MaxAttempts)
	h.Write(n.Payload)
	// Added only when present, so keys stored by Phase 1 still match.
	if n.ScheduledAt != nil {
		_, _ = fmt.Fprintf(h, "\x00scheduled_at=%d", n.ScheduledAt.UnixMicro())
	}
	if n.TimeoutSeconds != nil {
		_, _ = fmt.Fprintf(h, "\x00timeout_seconds=%d", *n.TimeoutSeconds)
	}
	return h.Sum(nil)
}

// ValidIdempotencyKey accepts 1-255 printable ASCII characters.
func ValidIdempotencyKey(k string) bool {
	if len(k) == 0 || len(k) > MaxKeyLength {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x20 || k[i] > 0x7e {
			return false
		}
	}
	return true
}
