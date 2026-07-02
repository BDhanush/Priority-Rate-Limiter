package ratelimit

import (
	"context"
	"sync"
	"testing"
	"time"
)

// fakeClock lets tests advance time explicitly instead of sleeping.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTestBucket(ratePerSec, capacity float64) (*TokenBucket, *fakeClock) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	tb := NewTokenBucket(ratePerSec, capacity)
	tb.setClock(clk.now)
	tb.tokens = capacity // deterministic starting state
	return tb, clk
}

func TestBurstThenEmpty(t *testing.T) {
	tb, _ := newTestBucket(10, 5) // 10/s, capacity 5
	for i := 0; i < 5; i++ {
		if !tb.TryTake() {
			t.Fatalf("burst take %d should succeed", i)
		}
	}
	if tb.TryTake() {
		t.Fatal("6th take should fail: bucket exhausted")
	}
}

func TestRefillOverTime(t *testing.T) {
	tb, clk := newTestBucket(10, 5)
	for i := 0; i < 5; i++ {
		tb.TryTake()
	}
	// 300ms at 10/s => 3 new tokens.
	clk.advance(300 * time.Millisecond)
	got := 0
	for tb.TryTake() {
		got++
	}
	if got != 3 {
		t.Fatalf("refilled %d tokens, want 3", got)
	}
}

func TestCapacitySaturates(t *testing.T) {
	tb, clk := newTestBucket(10, 5)
	for i := 0; i < 5; i++ {
		tb.TryTake()
	}
	clk.advance(1 * time.Hour) // would refill thousands, but caps at 5
	if got := tb.Tokens(); got != 5 {
		t.Fatalf("tokens=%v, want capped at 5", got)
	}
}

func TestWaitReturnsOnCancel(t *testing.T) {
	tb, _ := newTestBucket(1, 1) // slow refill, real clock via Wait's timer
	tb.setClock(time.Now)
	// Drain the single token, then Wait must block ~1s; cancel early.
	tb.TryTake()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := tb.Wait(ctx); err == nil {
		t.Fatal("Wait should return the context error when cancelled")
	}
}
