// Package queue is a bounded FIFO ring buffer, the per-level backing store
// for the priority scheduler. Not safe for concurrent use - the scheduler
// guards all of these with a single lock, so there's no point adding
// per-buffer locking here.
package queue

// RingBuffer is a fixed-capacity FIFO queue backed by a single slice.
//
// It has to be bounded: ingest runs at 500M-1T alerts/day while egress is
// capped at a few thousand/hour, so an unbounded queue would OOM in seconds.
// When full, Push reports failure and the caller decides what to drop.
type RingBuffer[T any] struct {
	buf  []T
	head int // index of the front element
	size int
}

// NewRingBuffer returns a buffer that holds up to capacity elements.
// capacity is clamped to a minimum of 1.
func NewRingBuffer[T any](capacity int) *RingBuffer[T] {
	if capacity < 1 {
		capacity = 1
	}
	return &RingBuffer[T]{buf: make([]T, capacity)}
}

func (r *RingBuffer[T]) Len() int    { return r.size }
func (r *RingBuffer[T]) Cap() int    { return len(r.buf) }
func (r *RingBuffer[T]) Empty() bool { return r.size == 0 }
func (r *RingBuffer[T]) Full() bool  { return r.size == len(r.buf) }

// Push appends v to the back. Returns false without mutating the buffer if
// it's full.
func (r *RingBuffer[T]) Push(v T) bool {
	if r.size == len(r.buf) {
		return false
	}
	tail := r.head + r.size
	if tail >= len(r.buf) {
		tail -= len(r.buf)
	}
	r.buf[tail] = v
	r.size++
	return true
}

// Pop removes and returns the front element. ok is false if the buffer is empty.
func (r *RingBuffer[T]) Pop() (v T, ok bool) {
	var zero T
	if r.size == 0 {
		return zero, false
	}
	v = r.buf[r.head]
	r.buf[r.head] = zero // drop the reference so GC can reclaim it
	r.head++
	if r.head == len(r.buf) {
		r.head = 0
	}
	r.size--
	return v, true
}
