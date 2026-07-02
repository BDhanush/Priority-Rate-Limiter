package activeset

import (
	"math/rand"
	"sort"
	"testing"
)

func TestPeekPopDescending(t *testing.T) {
	h := New()
	for _, lvl := range []int{5, 1, 100, 42, 99, 2} {
		h.Push(lvl)
	}
	want := []int{100, 99, 42, 5, 2, 1}
	for i, w := range want {
		if p, ok := h.Peek(); !ok || p != w {
			t.Fatalf("peek %d: got (%d,%v), want %d", i, p, ok, w)
		}
		if p, _ := h.Pop(); p != w {
			t.Fatalf("pop %d: got %d, want %d", i, p, w)
		}
	}
	if _, ok := h.Peek(); ok {
		t.Fatal("heap should be empty")
	}
}

func TestUniqueMembership(t *testing.T) {
	h := New()
	h.Push(7)
	h.Push(7) // ignored
	h.Push(7) // ignored
	if h.Len() != 1 {
		t.Fatalf("len=%d, want 1 (duplicates ignored)", h.Len())
	}
	if !h.Contains(7) {
		t.Fatal("should contain 7")
	}
	h.Pop()
	if h.Contains(7) || h.Len() != 0 {
		t.Fatal("after pop, 7 should be gone")
	}
}

func TestOutOfRangeIgnored(t *testing.T) {
	h := New()
	h.Push(0)
	h.Push(101)
	h.Push(-5)
	if h.Len() != 0 {
		t.Fatalf("out-of-range pushes must be ignored; len=%d", h.Len())
	}
}

// TestHeapMatchesSortedReference is a brute-force validator: push a random set
// of distinct levels, then Pop everything and assert the sequence equals the
// same set sorted in descending order.
func TestHeapMatchesSortedReference(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for trial := 0; trial < 500; trial++ {
		h := New()
		seen := map[int]bool{}
		var levels []int
		count := rng.Intn(MaxLevel + 1)
		for len(levels) < count {
			lvl := 1 + rng.Intn(MaxLevel)
			if seen[lvl] {
				continue
			}
			seen[lvl] = true
			levels = append(levels, lvl)
			h.Push(lvl)
		}
		ref := append([]int(nil), levels...)
		sort.Sort(sort.Reverse(sort.IntSlice(ref)))

		var got []int
		for {
			p, ok := h.Pop()
			if !ok {
				break
			}
			got = append(got, p)
		}
		if len(got) != len(ref) {
			t.Fatalf("trial %d: popped %d, want %d", trial, len(got), len(ref))
		}
		for i := range ref {
			if got[i] != ref[i] {
				t.Fatalf("trial %d: at %d got %d want %d", trial, i, got[i], ref[i])
			}
		}
	}
}

func BenchmarkPushPeekPop(b *testing.B) {
	h := New()
	h.Push(3)
	h.Push(50)
	h.Push(88)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lvl := 1 + i%MaxLevel
		h.Push(lvl)
		h.Peek()
		h.Pop()
	}
}
