// Package scheduler is the priority-aware admission scheduler (the
// "middleman") between a high-volume alert firehose and a rate-limited,
// expensive downstream (an LLM service).
//
// Each alert level 1..100 has its own bounded FIFO queue. When a level's
// queue goes from empty to non-empty, the level is pushed onto an active-level
// max-heap. The dispatcher, while the hourly budget allows, always serves the
// highest active level's front alert; when that drains its queue, the level
// is popped off the heap and the next-highest takes over.
//
// One lock guards the queues and the heap together, so "was this queue empty
// before the push?" and the heap update happen as a single atomic step. A
// sync.Cond parks the dispatcher while nothing is active - channels won't do
// here since select picks randomly among ready cases and can't honor priority.
package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"priority-ratelimiter/internal/activeset"
	"priority-ratelimiter/internal/queue"
	"priority-ratelimiter/internal/ratelimit"
)

// MaxLevel is the highest (most urgent) alert priority.
const MaxLevel = activeset.MaxLevel

// Alert is the unit of work flowing through the scheduler.
type Alert struct {
	ID    uint64
	Level uint8     // 1..MaxLevel; larger == higher priority
	Seq   uint64    // per-level submission sequence, used to verify FIFO in tests
	Born  time.Time // enqueue time, for age/latency metrics
}

// Scheduler is safe for concurrent Submit from many producers alongside a
// single Run dispatcher.
type Scheduler struct {
	mu     sync.Mutex
	cond   *sync.Cond
	queues [MaxLevel + 1]*queue.RingBuffer[Alert] // per-level FIFO; [0] unused
	active *activeset.Heap                        // max-heap of non-empty levels
	closed bool

	rl *ratelimit.TokenBucket

	// Metrics are atomic so Snapshot never contends with the hot path.
	submitted  [MaxLevel + 1]atomic.Uint64
	dispatched [MaxLevel + 1]atomic.Uint64
	dropped    [MaxLevel + 1]atomic.Uint64
}

// New builds a scheduler with the given per-level capacity and rate limiter.
func New(capacityPerLevel int, rl *ratelimit.TokenBucket) *Scheduler {
	s := &Scheduler{rl: rl, active: activeset.New()}
	s.cond = sync.NewCond(&s.mu)
	for lvl := 1; lvl <= MaxLevel; lvl++ {
		s.queues[lvl] = queue.NewRingBuffer[Alert](capacityPerLevel)
	}
	return s
}

// Submit enqueues a at its level. Returns false if dropped: invalid level,
// scheduler closed, or that level's queue is full (we drop the newest alert
// rather than let memory grow without bound).
//
// If the level's queue was empty before this push, the level is registered
// as active and the dispatcher is woken.
func (s *Scheduler) Submit(a Alert) bool {
	lvl := int(a.Level)
	if lvl < 1 || lvl > MaxLevel {
		return false
	}
	s.submitted[lvl].Add(1)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.dropped[lvl].Add(1)
		return false
	}
	wasEmpty := s.queues[lvl].Empty()
	if !s.queues[lvl].Push(a) {
		s.mu.Unlock()
		s.dropped[lvl].Add(1)
		return false
	}
	if wasEmpty {
		s.active.Push(lvl)
		s.cond.Signal()
	}
	s.mu.Unlock()
	return true
}

// Run is the dispatch loop. It blocks until ctx is cancelled, invoking send
// for each admitted alert in strict priority order, paced by the rate
// limiter. Only one Run should be active per scheduler.
func (s *Scheduler) Run(ctx context.Context, send func(Alert)) {
	go func() {
		<-ctx.Done()
		s.mu.Lock()
		s.cond.Broadcast() // wake the parked dispatcher so it can see ctx is done
		s.mu.Unlock()
	}()

	for {
		s.mu.Lock()
		for s.active.Len() == 0 {
			if ctx.Err() != nil {
				s.mu.Unlock()
				return
			}
			s.cond.Wait()
		}
		s.mu.Unlock()

		if ctx.Err() != nil {
			return
		}

		// Only take a token once we know there's work, so idle time never
		// wastes budget - tokens just accrue (up to capacity) for the next burst.
		if err := s.rl.Wait(ctx); err != nil {
			return
		}

		if a, ok := s.selectAndPop(); ok {
			s.dispatched[int(a.Level)].Add(1)
			send(a)
		}
	}
}

// selectAndPop dispatches the front alert of the highest active level,
// popping that level off the heap if the alert emptied its queue. ok is
// false only if nothing is active.
func (s *Scheduler) selectAndPop() (Alert, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		lvl, ok := s.active.Peek()
		if !ok {
			return Alert{}, false
		}
		if s.queues[lvl].Empty() {
			// Shouldn't happen while the invariant holds; drop the stale
			// entry defensively and try the next one.
			s.active.Pop()
			continue
		}
		a, _ := s.queues[lvl].Pop()
		if s.queues[lvl].Empty() {
			s.active.Pop()
		}
		return a, true
	}
}

// DrainAll pops every queued alert synchronously in strict priority order,
// ignoring the rate limiter. Used for deterministic testing and graceful
// shutdown.
func (s *Scheduler) DrainAll(send func(Alert)) {
	for {
		a, ok := s.selectAndPop()
		if !ok {
			return
		}
		s.dispatched[int(a.Level)].Add(1)
		send(a)
	}
}

// Close marks the scheduler closed so further Submits are rejected.
func (s *Scheduler) Close() {
	s.mu.Lock()
	s.closed = true
	s.cond.Broadcast()
	s.mu.Unlock()
}

// TotalDepth returns the total number of queued alerts across all levels.
func (s *Scheduler) TotalDepth() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for lvl := 1; lvl <= MaxLevel; lvl++ {
		total += s.queues[lvl].Len()
	}
	return total
}

// ActiveLevels returns how many levels are currently non-empty.
func (s *Scheduler) ActiveLevels() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active.Len()
}

// LevelStat is a per-level metrics row.
type LevelStat struct {
	Level      int
	Submitted  uint64
	Dispatched uint64
	Dropped    uint64
	Depth      uint64
}

// Stats is a snapshot of scheduler counters.
type Stats struct {
	Levels                                            [MaxLevel + 1]LevelStat
	TotSubmitted, TotDispatched, TotDropped, TotDepth uint64
}

// Snapshot captures a consistent-enough view of all counters.
func (s *Scheduler) Snapshot() Stats {
	var st Stats
	s.mu.Lock()
	for lvl := 1; lvl <= MaxLevel; lvl++ {
		d := uint64(s.queues[lvl].Len())
		sub := s.submitted[lvl].Load()
		dis := s.dispatched[lvl].Load()
		drp := s.dropped[lvl].Load()
		st.Levels[lvl] = LevelStat{Level: lvl, Submitted: sub, Dispatched: dis, Dropped: drp, Depth: d}
		st.TotSubmitted += sub
		st.TotDispatched += dis
		st.TotDropped += drp
		st.TotDepth += d
	}
	s.mu.Unlock()
	return st
}
