package api

import (
	"context"
	"testing"
	"time"
)

func TestRateLimiter(t *testing.T) {
	l := newRateLimiter(10, 2)
	now := l.last
	for i, want := range []bool{true, true, false} {
		if ok, _ := l.allow(now); ok != want {
			t.Fatalf("call %d: %v", i, ok)
		}
	}
	if _, wait := l.allow(now); wait <= 0 || wait > 100*time.Millisecond {
		t.Fatalf("wait %v", wait)
	}
	if ok, _ := l.allow(now.Add(100 * time.Millisecond)); !ok {
		t.Fatal("token not refilled")
	}
	if newRateLimiter(0, 5) != nil {
		t.Fatal("rate 0 means unlimited")
	}
}

func TestCapacityCountsItsOwnAdmissions(t *testing.T) {
	calls := 0
	c := &capacity{limit: 3, count: func(context.Context, int) (int, error) { calls++; return 1, nil }}
	var admitted int
	for range 10 {
		if ok, err := c.reserve(context.Background()); err != nil {
			t.Fatal(err)
		} else if ok {
			admitted++
		}
	}
	if admitted != 2 || calls != 1 {
		t.Fatalf("admitted %d with %d counts", admitted, calls)
	}
}
