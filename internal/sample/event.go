package sample

import (
	"sync"
	"time"
)

type Event struct {
	ID         uint64    `json:"id"`
	At         time.Time `json:"at"`
	Kind       string    `json:"kind"`
	Session    uint64    `json:"session,omitempty"`
	Stream     string    `json:"stream,omitempty"`
	Batch      uint64    `json:"batch,omitempty"`
	First      uint64    `json:"first_seq,omitempty"`
	Last       uint64    `json:"last_seq,omitempty"`
	Generation uint64    `json:"generation,omitempty"`
	Attempt    int       `json:"attempt,omitempty"`
	Records    int       `json:"records,omitempty"`
	Reason     string    `json:"reason,omitempty"`
	HeadUS     int64     `json:"head_us,omitempty"`
	WireBytes  int       `json:"wire_bytes,omitempty"`
}

type EventsQuery struct {
	After   uint64
	Session uint64
	Kind    string
	Limit   int
}

type EventPage struct {
	Earliest uint64  `json:"earliest"`
	Latest   uint64  `json:"latest"`
	Next     uint64  `json:"next"`
	Gap      bool    `json:"gap"`
	More     bool    `json:"more"`
	Events   []Event `json:"events"`
}

type Journal struct {
	mu       sync.RWMutex
	sequence uint64
	entries  []Event
	changed  chan struct{}
}

func NewJournal(capacity int) *Journal {
	return &Journal{entries: make([]Event, max(1, capacity))}
}

func (j *Journal) Append(event Event) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sequence++
	event.ID = j.sequence
	position := (j.sequence - 1) % uint64(len(j.entries))
	j.entries[position] = event
	if j.changed != nil {
		close(j.changed)
		j.changed = nil
	}
}

func (j *Journal) Read(query EventsQuery) EventPage {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.readLocked(query)
}

func (j *Journal) readLocked(query EventsQuery) EventPage {
	limit := min(max(1, query.Limit), 512)
	page := EventPage{Latest: j.sequence, Next: query.After, Events: make([]Event, 0, limit)}
	if j.sequence == 0 {
		return page
	}
	capacity := uint64(len(j.entries))
	page.Earliest = j.sequence - min(capacity, j.sequence) + 1
	page.Gap = query.After < page.Earliest-1
	if query.After >= j.sequence {
		return page
	}
	first := max(query.After+1, page.Earliest)
	for id := first; id <= j.sequence; id++ {
		event := j.entries[(id-1)%capacity]
		if (query.Session != 0 && event.Session != query.Session) || (query.Kind != "" && event.Kind != query.Kind) {
			page.Next = id
			continue
		}
		if len(page.Events) == limit {
			page.More = true
			break
		}
		page.Events = append(page.Events, event)
		page.Next = id
	}
	return page
}
