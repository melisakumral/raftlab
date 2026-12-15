// Package sim provides the deterministic building blocks of the simulator:
// a time-ordered event queue and a seeded random source. Nothing in it reads
// the wall clock, so a run is fully determined by its seed and inputs.
package sim

import "container/heap"

// Time is simulated time in milliseconds since the start of a run.
type Time = int64

// Item is a queued value with its due time. Seq breaks ties between items
// due at the same time: the one pushed first comes out first.
type Item[T any] struct {
	At    Time
	Seq   uint64
	Value T
}

// Queue is a priority queue of items ordered by (At, Seq).
type Queue[T any] struct {
	h   itemHeap[T]
	seq uint64
}

// Push schedules v at time at and returns its sequence number.
func (q *Queue[T]) Push(at Time, v T) uint64 {
	q.seq++
	heap.Push(&q.h, Item[T]{At: at, Seq: q.seq, Value: v})
	return q.seq
}

// Pop removes and returns the earliest item.
func (q *Queue[T]) Pop() (Item[T], bool) {
	if len(q.h) == 0 {
		return Item[T]{}, false
	}
	return heap.Pop(&q.h).(Item[T]), true
}

// Peek returns the earliest item without removing it.
func (q *Queue[T]) Peek() (Item[T], bool) {
	if len(q.h) == 0 {
		return Item[T]{}, false
	}
	return q.h[0], true
}

// Len returns the number of queued items.
func (q *Queue[T]) Len() int { return len(q.h) }

type itemHeap[T any] []Item[T]

func (h itemHeap[T]) Len() int { return len(h) }
func (h itemHeap[T]) Less(i, j int) bool {
	if h[i].At != h[j].At {
		return h[i].At < h[j].At
	}
	return h[i].Seq < h[j].Seq
}
func (h itemHeap[T]) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *itemHeap[T]) Push(x any)   { *h = append(*h, x.(Item[T])) }
func (h *itemHeap[T]) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	var zero Item[T]
	old[n-1] = zero
	*h = old[:n-1]
	return it
}
