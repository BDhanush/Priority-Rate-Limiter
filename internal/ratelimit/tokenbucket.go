// Package ratelimit paces dispatch to the downstream LLM service with a
// token bucket: tokens accrue at a fixed rate and cap at some capacity,
// which allows a burst after idle time but never exceeds the hourly budget.
package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

// TokenBucket is a thread-safe rate limiter. Wait blocks until a token is
// available; TryTake never blocks. The clock is injectable so tests can
// advance time deterministically instead of sleeping.
type TokenBucket struct {
	mu         sync.Mutex
	tokens     float64
	capacity   float64
	ratePerSec float64
	last       time.Time
	now        func() time.Time
}

// NewTokenBucket returns a bucket that admits ratePerSec tokens/second, up to
// capacity tokens. It starts full so an idle system can burst immediately.
func NewTokenBucket(ratePerSec, capacity float64) *TokenBucket {
	if capacity < 1 {
		capacity = 1
	}
	return &TokenBucket{
		tokens:     capacity,
		capacity:   capacity,
		ratePerSec: ratePerSec,
		now:        time.Now,
		last:       time.Now(),
	}
}

// PerHour is a convenience constructor for "N admissions per hour".
func PerHour(perHour, capacity float64) *TokenBucket {
	return NewTokenBucket(perHour/3600.0, capacity)
}

// refill credits tokens for elapsed wall-clock time. Caller must hold mu.
func (tb *TokenBucket) refill() {
	now := tb.now()
	if elapsed := now.Sub(tb.last).Seconds(); elapsed > 0 {
		tb.tokens = math.Min(tb.capacity, tb.tokens+elapsed*tb.ratePerSec)
		tb.last = now
	}
}

// TryTake consumes one token and returns true, or false if none is available.
func (tb *TokenBucket) TryTake() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.refill()
	if tb.tokens < 1 {
		return false
	}
	tb.tokens--
	return true
}

// Wait blocks until a token is consumed or ctx is cancelled, sleeping until
// the next token rather than busy-polling.
func (tb *TokenBucket) Wait(ctx context.Context) error {
	for {
		tb.mu.Lock()
		tb.refill()
		if tb.tokens >= 1 {
			tb.tokens--
			tb.mu.Unlock()
			return nil
		}
		wait := time.Duration((1 - tb.tokens) / tb.ratePerSec * float64(time.Second))
		tb.mu.Unlock()
		if wait < time.Millisecond {
			wait = time.Millisecond
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Tokens returns the current token count (for tests/metrics).
func (tb *TokenBucket) Tokens() float64 {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.refill()
	return tb.tokens
}

// setClock swaps the clock. Used by tests only.
func (tb *TokenBucket) setClock(now func() time.Time) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.now = now
	tb.last = now()
}
