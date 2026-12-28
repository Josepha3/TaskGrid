package api

import (
	"context"
	"math"
	"sync"
	"time"
)

// rateLimiter is a token bucket. It limits one API process, not the cluster.
type rateLimiter struct {
	mu          sync.Mutex
	rate, burst float64
	tokens      float64
	last        time.Time
}

func newRateLimiter(rate, burst int) *rateLimiter {
	if rate <= 0 {
		return nil
	}
	b := float64(max(burst, 1))
	return &rateLimiter{rate: float64(rate), burst: b, tokens: b, last: time.Now()}
}

// allow takes a token, or reports how long until there is one.
func (l *rateLimiter) allow(now time.Time) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tokens = math.Min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	l.last = now
	if l.tokens >= 1 {
		l.tokens--
		return true, 0
	}
	return false, time.Duration((1 - l.tokens) / l.rate * float64(time.Second))
}

const depthTTL = 500 * time.Millisecond

// capacity bounds the number of waiting jobs. The count is cached, so the
// bound is approximate: each API process can overshoot by what other processes
// accept within depthTTL.
type capacity struct {
	mu    sync.Mutex
	limit int
	depth int
	read  time.Time
	count func(ctx context.Context, limit int) (int, error)
}

// reserve claims room for one job.
func (c *capacity) reserve(ctx context.Context) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Since(c.read) >= depthTTL {
		n, err := c.count(ctx, c.limit)
		if err != nil {
			return false, err
		}
		c.depth, c.read = n, time.Now()
	}
	if c.depth >= c.limit {
		return false, nil
	}
	c.depth++
	return true, nil
}
