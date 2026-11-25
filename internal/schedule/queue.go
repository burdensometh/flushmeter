package schedule

import (
	"container/heap"
	"errors"
	"sort"
	"time"
)

type Kind uint8

const (
	Flush Kind = iota + 1
	Retry
)

func (k Kind) String() string {
	switch k {
	case Flush:
		return "flush"
	case Retry:
		return "retry"
	default:
		return "unknown"
	}
}

type Key struct {
	Kind   Kind
	Stream string
	Batch  uint64
}

func FlushKey(stream string) Key {
	return Key{Kind: Flush, Stream: stream}
}

func RetryKey(batch uint64) Key {
	return Key{Kind: Retry, Batch: batch}
}

type Event struct {
	Key     Key
	At      time.Time
	created uint64
	index   int
}

type eventHeap []*Event

func (h eventHeap) Len() int {
	return len(h)
}

func eventBefore(left, right *Event) bool {
	if !left.At.Equal(right.At) {
		return left.At.Before(right.At)
	}
	return left.created < right.created
}

func (h eventHeap) Less(i, j int) bool {
	return eventBefore(h[i], h[j])
}

func (h eventHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *eventHeap) Push(value any) {
	item := value.(*Event)
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *eventHeap) Pop() any {
	old := *h
	index := len(old) - 1
	item := old[index]
	old[index] = nil
	*h = old[:index]
	item.index = -1
	return item
}

var ErrCapacity = errors.New("deadline queue is full")

type Queue struct {
	slots     eventHeap
	keys      map[Key]*Event
	counter   uint64
	capacity  int
	highWater int
	replaced  uint64
	canceled  uint64
	fired     uint64
}

func NewQueue(capacity int) *Queue {
	return &Queue{capacity: capacity, keys: make(map[Key]*Event)}
}

func (q *Queue) Arm(key Key, at time.Time) error {
	if event := q.keys[key]; event != nil {
		if !at.Equal(event.At) {
			event.At = at
			heap.Fix(&q.slots, event.index)
			q.replaced++
		}
		return nil
	}
	if len(q.slots) == q.capacity {
		return ErrCapacity
	}
	q.counter++
	event := &Event{Key: key, At: at, created: q.counter}
	heap.Push(&q.slots, event)
	q.keys[key] = event
	if len(q.slots) > q.highWater {
		q.highWater = len(q.slots)
	}
	return nil
}

func (q *Queue) Cancel(key Key) bool {
	event := q.keys[key]
	if event == nil {
		return false
	}
	heap.Remove(&q.slots, event.index)
	delete(q.keys, key)
	q.canceled++
	return true
}

func (q *Queue) Peek() (Event, bool) {
	if len(q.slots) == 0 {
		return Event{}, false
	}
	return *q.slots[0], true
}

func (q *Queue) PopDue(now time.Time) (Event, bool) {
	if len(q.slots) == 0 || q.slots[0].At.After(now) {
		return Event{}, false
	}
	event := heap.Pop(&q.slots).(*Event)
	delete(q.keys, event.Key)
	q.fired++
	return *event, true
}

type QueueView struct {
	Pending   int            `json:"pending"`
	HighWater int            `json:"high_water"`
	Replaced  uint64         `json:"replaced"`
	Canceled  uint64         `json:"canceled"`
	Fired     uint64         `json:"fired"`
	Next      *DeadlineView  `json:"next,omitempty"`
	Events    []DeadlineView `json:"events,omitempty"`
}

type DeadlineView struct {
	Kind   string    `json:"kind"`
	Stream string    `json:"stream,omitempty"`
	Batch  uint64    `json:"batch,omitempty"`
	At     time.Time `json:"at"`
}

func (e Event) view() DeadlineView {
	return DeadlineView{e.Key.Kind.String(), e.Key.Stream, e.Key.Batch, e.At}
}

func (q *Queue) View(detail bool) QueueView {
	report := QueueView{
		Pending: len(q.slots), HighWater: q.highWater,
		Replaced: q.replaced, Canceled: q.canceled, Fired: q.fired,
	}
	if event, exists := q.Peek(); exists {
		view := event.view()
		report.Next = &view
	}
	if detail {
		ordered := append([]*Event(nil), q.slots...)
		sort.Slice(ordered, func(i, j int) bool {
			return eventBefore(ordered[i], ordered[j])
		})
		report.Events = make([]DeadlineView, 0, len(ordered))
		for _, event := range ordered {
			report.Events = append(report.Events, event.view())
		}
	}
	return report
}
