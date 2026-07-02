package scheduler

import (
	"context"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"priority-ratelimiter/internal/ratelimit"
)

// unlimited returns a limiter that never blocks, so tests exercise scheduling
// logic without waiting on wall-clock pacing.
func unlimited() *ratelimit.TokenBucket {
	return ratelimit.NewTokenBucket(1e12, 1e12)
}

// TestStrictPriorityOrdering is a brute-force / model-based validator.
//
// We submit a shuffled multiset of levels, then DrainAll. With strict priority
// and no arrivals during the drain, the reference model is simply "the input
// levels sorted in descending order". We assert the scheduler's dispatch
// sequence equals that reference exactly.
func TestStrictPriorityOrdering(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const N = 20000
	s := New(N, unlimited())

	inputLevels := make([]int, 0, N)
	for i := 0; i < N; i++ {
		lvl := 1 + rng.Intn(MaxLevel)
		inputLevels = append(inputLevels, lvl)
		s.Submit(Alert{ID: uint64(i), Level: uint8(lvl)})
	}

	// Reference model: highest level first.
	reference := append([]int(nil), inputLevels...)
	sort.Sort(sort.Reverse(sort.IntSlice(reference)))

	got := make([]int, 0, N)
	s.DrainAll(func(a Alert) { got = append(got, int(a.Level)) })

	if len(got) != len(reference) {
		t.Fatalf("dispatched %d alerts, want %d", len(got), len(reference))
	}
	for i := range reference {
		if got[i] != reference[i] {
			t.Fatalf("priority order mismatch at %d: got level %d, want %d", i, got[i], reference[i])
		}
	}
}

// TestFIFOWithinLevel verifies that alerts at the same level are dispatched in
// submission order (per-level fairness / no reordering within a priority).
func TestFIFOWithinLevel(t *testing.T) {
	const N = 5000
	s := New(N, unlimited())
	for i := 0; i < N; i++ {
		s.Submit(Alert{ID: uint64(i), Level: 50, Seq: uint64(i)})
	}
	var prev int64 = -1
	s.DrainAll(func(a Alert) {
		if int64(a.Seq) != prev+1 {
			t.Fatalf("FIFO violated: got seq %d after %d", a.Seq, prev)
		}
		prev = int64(a.Seq)
	})
	if prev != N-1 {
		t.Fatalf("drained up to seq %d, want %d", prev, N-1)
	}
}

// TestConservationUnderConcurrency is a stress test: many producers submit
// concurrently while a single dispatcher runs under a real (fast) limiter.
// The invariant that must ALWAYS hold, drops or not, is:
//
//	submitted == dispatched + dropped + still-queued   (per level and overall)
//
// Run with `-race` to also catch data races on the shared structure.
func TestConservationUnderConcurrency(t *testing.T) {
	// Small per-level capacity so drops actually happen and are accounted for.
	s := New(64, ratelimit.NewTokenBucket(2_000_000, 50_000))

	ctx, cancel := context.WithCancel(context.Background())
	var dispatched atomic.Uint64
	go s.Run(ctx, func(a Alert) { dispatched.Add(1) })

	const producers = 8
	const perProducer = 50_000
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < perProducer; i++ {
				lvl := 1 + rng.Intn(MaxLevel)
				s.Submit(Alert{Level: uint8(lvl)})
			}
		}(int64(p))
	}
	wg.Wait()

	// Let the dispatcher drain whatever fits within the budget, then stop.
	deadline := time.After(3 * time.Second)
	for {
		if s.TotalDepth() == 0 {
			break
		}
		select {
		case <-deadline:
			goto stop
		case <-time.After(2 * time.Millisecond):
		}
	}
stop:
	cancel()
	time.Sleep(20 * time.Millisecond) // let Run observe cancellation

	st := s.Snapshot()
	const wantSubmitted = producers * perProducer
	if st.TotSubmitted != wantSubmitted {
		t.Fatalf("submitted total = %d, want %d", st.TotSubmitted, wantSubmitted)
	}
	if got := st.TotDispatched + st.TotDropped + st.TotDepth; got != wantSubmitted {
		t.Fatalf("conservation violated: dispatched(%d)+dropped(%d)+queued(%d)=%d, want %d",
			st.TotDispatched, st.TotDropped, st.TotDepth, got, wantSubmitted)
	}
	// Per-level conservation too.
	for lvl := 1; lvl <= MaxLevel; lvl++ {
		ls := st.Levels[lvl]
		if ls.Dispatched+ls.Dropped+ls.Depth != ls.Submitted {
			t.Fatalf("level %d conservation violated: %d+%d+%d != %d",
				lvl, ls.Dispatched, ls.Dropped, ls.Depth, ls.Submitted)
		}
	}
	if dispatched.Load() != st.TotDispatched {
		t.Fatalf("callback count %d != metric %d", dispatched.Load(), st.TotDispatched)
	}
}

// TestActiveHeapTransitions checks that the active heap tracks exactly the
// non-empty levels: it grows on empty->non-empty and shrinks on the reverse,
// and dispatch order follows the heap maximum.
func TestActiveHeapTransitions(t *testing.T) {
	s := New(4, unlimited())
	if s.ActiveLevels() != 0 {
		t.Fatal("fresh scheduler should have no active levels")
	}
	// Two alerts each at three spread-out levels.
	for _, lvl := range []int{1, 50, 100} {
		s.Submit(Alert{Level: uint8(lvl)})
		s.Submit(Alert{Level: uint8(lvl)})
	}
	if s.ActiveLevels() != 3 {
		t.Fatalf("active levels = %d, want 3", s.ActiveLevels())
	}
	var got []int
	s.DrainAll(func(a Alert) { got = append(got, int(a.Level)) })
	// Highest level fully drained first, then next, then lowest.
	want := []int{100, 100, 50, 50, 1, 1}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("dispatch order at %d: got %d want %d", i, got[i], want[i])
		}
	}
	if s.ActiveLevels() != 0 {
		t.Fatalf("after drain active levels = %d, want 0", s.ActiveLevels())
	}
}

// --- benchmarks ----------------------------------------------------------

// BenchmarkHotPath measures a submit immediately followed by a dispatch, which
// keeps queue depth bounded (~1) and reflects steady-state throughput: one in,
// one out. This is the number that matters for "how fast is the middleman".
func BenchmarkHotPath(b *testing.B) {
	s := New(1024, unlimited())
	sink := func(Alert) {}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Submit(Alert{Level: uint8(1 + i%MaxLevel)})
		s.DrainAll(sink)
	}
}

// BenchmarkSubmitOverload measures Submit into a saturated scheduler, i.e. the
// drop path exercised when offered load vastly exceeds capacity (our scenario).
func BenchmarkSubmitOverload(b *testing.B) {
	s := New(64, unlimited())
	// Pre-fill so most submits hit the full/drop branch.
	for lvl := 1; lvl <= MaxLevel; lvl++ {
		for i := 0; i < 64; i++ {
			s.Submit(Alert{Level: uint8(lvl)})
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Submit(Alert{Level: uint8(1 + i%MaxLevel)})
	}
}

// (Heap peek/pop selection is benchmarked in package activeset via
// BenchmarkPushPeekPop; the end-to-end submit->dispatch path is BenchmarkHotPath.)
