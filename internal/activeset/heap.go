// Package activeset is the middleman's "active alert level" priority queue:
// a binary max-heap holding the levels (1..100) whose per-level queue
// currently has something in it.
//
// The scheduler only pushes a level here on an empty->non-empty transition
// and only pops it on the reverse, and dispatch always drains the current
// top level first, so the level being removed is always the heap max - a
// plain binary heap is enough, no decrease-key or arbitrary delete needed.
package activeset

// MaxLevel is the highest alert level; the heap holds values in [1, MaxLevel].
const MaxLevel = 100

// Heap is a binary max-heap of alert levels, each present at most once.
type Heap struct {
	data    []int              // heap-ordered levels; data[0] is the maximum
	present [MaxLevel + 1]bool // O(1) membership check
}

// New returns an empty heap sized for the level range.
func New() *Heap {
	return &Heap{data: make([]int, 0, MaxLevel)}
}

// Len reports how many levels are active.
func (h *Heap) Len() int { return len(h.data) }

// Contains reports whether a level is currently active.
func (h *Heap) Contains(level int) bool {
	return level >= 1 && level <= MaxLevel && h.present[level]
}

// Peek returns the highest active level without removing it.
func (h *Heap) Peek() (level int, ok bool) {
	if len(h.data) == 0 {
		return 0, false
	}
	return h.data[0], true
}

// Push adds level to the active set. A no-op if out of range or already
// present, so a stray double-notify can't break the at-most-once invariant.
func (h *Heap) Push(level int) {
	if level < 1 || level > MaxLevel || h.present[level] {
		return
	}
	h.present[level] = true
	h.data = append(h.data, level)
	h.siftUp(len(h.data) - 1)
}

// Pop removes and returns the maximum active level.
func (h *Heap) Pop() (level int, ok bool) {
	n := len(h.data)
	if n == 0 {
		return 0, false
	}
	top := h.data[0]
	h.data[0] = h.data[n-1]
	h.data = h.data[:n-1]
	if len(h.data) > 0 {
		h.siftDown(0)
	}
	h.present[top] = false
	return top, true
}

func (h *Heap) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if h.data[parent] >= h.data[i] {
			break
		}
		h.data[parent], h.data[i] = h.data[i], h.data[parent]
		i = parent
	}
}

func (h *Heap) siftDown(i int) {
	n := len(h.data)
	for {
		largest, l, r := i, 2*i+1, 2*i+2
		if l < n && h.data[l] > h.data[largest] {
			largest = l
		}
		if r < n && h.data[r] > h.data[largest] {
			largest = r
		}
		if largest == i {
			break
		}
		h.data[i], h.data[largest] = h.data[largest], h.data[i]
		i = largest
	}
}
