package sim

import "testing"

func TestQueueOrdersByTimeThenSeq(t *testing.T) {
	var q Queue[string]
	q.Push(30, "c")
	q.Push(10, "a1")
	q.Push(20, "b")
	q.Push(10, "a2")
	want := []string{"a1", "a2", "b", "c"}
	for i, w := range want {
		it, ok := q.Pop()
		if !ok || it.Value != w {
			t.Fatalf("pop %d = %q, %v; want %q", i, it.Value, ok, w)
		}
	}
	if _, ok := q.Pop(); ok {
		t.Fatal("pop on empty queue reported an item")
	}
}

func TestQueuePeekDoesNotRemove(t *testing.T) {
	var q Queue[int]
	if _, ok := q.Peek(); ok {
		t.Fatal("peek on empty queue")
	}
	q.Push(5, 1)
	q.Push(3, 2)
	if it, _ := q.Peek(); it.Value != 2 || it.At != 3 {
		t.Fatalf("peek = %+v", it)
	}
	if q.Len() != 2 {
		t.Fatalf("len = %d", q.Len())
	}
}

func TestRNGIsDeterministic(t *testing.T) {
	a, b := NewRNG(42), NewRNG(42)
	for i := 0; i < 1000; i++ {
		if x, y := a.Range(150, 300), b.Range(150, 300); x != y {
			t.Fatalf("draw %d differs: %d vs %d", i, x, y)
		}
	}
	c := NewRNG(43)
	same := true
	for i := 0; i < 20; i++ {
		if a.Intn(1000) != c.Intn(1000) {
			same = false
		}
	}
	if same {
		t.Fatal("different seeds produced the same sequence")
	}
}

func TestRNGBounds(t *testing.T) {
	g := NewRNG(1)
	for i := 0; i < 500; i++ {
		if v := g.Range(10, 20); v < 10 || v >= 20 {
			t.Fatalf("range out of bounds: %d", v)
		}
	}
	if g.Range(5, 5) != 5 || g.Intn(0) != 0 {
		t.Fatal("degenerate bounds")
	}
	if g.Chance(0) || !g.Chance(1) {
		t.Fatal("chance edges")
	}
}
