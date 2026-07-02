package queue

import "testing"

func TestFIFOOrder(t *testing.T) {
	r := NewRingBuffer[int](8)
	for i := 0; i < 8; i++ {
		if !r.Push(i) {
			t.Fatalf("push %d failed unexpectedly", i)
		}
	}
	for i := 0; i < 8; i++ {
		v, ok := r.Pop()
		if !ok || v != i {
			t.Fatalf("pop %d: got (%d,%v), want (%d,true)", i, v, ok, i)
		}
	}
}

func TestBoundedDropsNewest(t *testing.T) {
	r := NewRingBuffer[int](3)
	for i := 0; i < 3; i++ {
		if !r.Push(i) {
			t.Fatalf("push %d should succeed", i)
		}
	}
	if r.Push(99) {
		t.Fatal("push into full buffer should return false")
	}
	if !r.Full() || r.Len() != 3 {
		t.Fatalf("expected full buffer of 3, got len=%d full=%v", r.Len(), r.Full())
	}
	// The rejected element (99) must not be present; contents stay 0,1,2.
	for i := 0; i < 3; i++ {
		if v, _ := r.Pop(); v != i {
			t.Fatalf("want %d, got %d", i, v)
		}
	}
}

func TestWraparound(t *testing.T) {
	r := NewRingBuffer[int](4)
	// Fill, drain half, refill to force the tail to wrap past the physical end.
	r.Push(1)
	r.Push(2)
	r.Push(3)
	r.Pop() // remove 1
	r.Pop() // remove 2
	r.Push(4)
	r.Push(5) // wraps
	r.Push(6) // now full: 3,4,5,6
	if r.Len() != 4 {
		t.Fatalf("len=%d, want 4", r.Len())
	}
	want := []int{3, 4, 5, 6}
	for _, w := range want {
		if v, ok := r.Pop(); !ok || v != w {
			t.Fatalf("wraparound order: got %d, want %d", v, w)
		}
	}
}

func TestPopEmpty(t *testing.T) {
	r := NewRingBuffer[int](2)
	if _, ok := r.Pop(); ok {
		t.Fatal("pop on empty should return ok=false")
	}
}

func TestMinCapacity(t *testing.T) {
	r := NewRingBuffer[int](0)
	if r.Cap() != 1 {
		t.Fatalf("capacity clamped to %d, want 1", r.Cap())
	}
}
