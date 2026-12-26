package jobs

import (
	"encoding/base64"
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Page size bounds for listing.
const (
	DefaultPageSize = 20
	MaxPageSize     = 100
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// ValidID reports whether s is a textual UUID.
func ValidID(s string) bool { return uuidPattern.MatchString(s) }

// Cursor is the sort key of the last row on a page.
type Cursor struct {
	CreatedAt time.Time
	ID        string
}

// Encode returns the opaque form of the cursor. Microseconds match the
// precision of timestamptz.
func (c Cursor) Encode() string {
	return base64.RawURLEncoding.EncodeToString(
		[]byte(strconv.FormatInt(c.CreatedAt.UnixMicro(), 10) + "|" + c.ID))
}

// DecodeCursor parses a value produced by Encode.
func DecodeCursor(s string) (Cursor, error) {
	bad := errors.New("is not a valid cursor")
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return Cursor{}, bad
	}
	ts, id, ok := strings.Cut(string(b), "|")
	if !ok || !ValidID(id) {
		return Cursor{}, bad
	}
	us, err := strconv.ParseInt(ts, 10, 64)
	// Bounds keep the value inside the range PostgreSQL accepts.
	if err != nil || us < 0 || us > 253402300799999999 {
		return Cursor{}, bad
	}
	return Cursor{CreatedAt: time.UnixMicro(us).UTC(), ID: id}, nil
}

// ListFilter selects a page of jobs. Empty Status or Type means "any".
type ListFilter struct {
	Status Status
	Type   string
	Limit  int
	After  *Cursor
}

// ParseListFilter validates list query parameters.
func ParseListFilter(q url.Values) (ListFilter, error) {
	f := ListFilter{Limit: DefaultPageSize}
	var errs []FieldError
	add := func(field, msg string) { errs = append(errs, FieldError{field, msg}) }

	for name, values := range q {
		if len(values) != 1 {
			add(name, "must be given only once")
			continue
		}
		v := values[0]
		switch name {
		case "limit":
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > MaxPageSize {
				add(name, "must be an integer between 1 and "+strconv.Itoa(MaxPageSize))
				continue
			}
			f.Limit = n
		case "status":
			if !Status(v).Valid() {
				add(name, "is not a known status")
				continue
			}
			f.Status = Status(v)
		case "type":
			if !ValidType(v) {
				add(name, "is not a valid job type")
				continue
			}
			f.Type = v
		case "cursor":
			c, err := DecodeCursor(v)
			if err != nil {
				add(name, err.Error())
				continue
			}
			f.After = &c
		default:
			add(name, "unknown query parameter")
		}
	}
	if len(errs) > 0 {
		return ListFilter{}, &ValidationError{errs}
	}
	return f, nil
}
