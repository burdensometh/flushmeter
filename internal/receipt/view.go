package receipt

import "time"

type Counters struct {
	FirstWrites      uint64 `json:"first_writes"`
	Retries          uint64 `json:"retries"`
	ConfirmedBatches uint64 `json:"confirmed_batches"`
	ConfirmedRecords uint64 `json:"confirmed_records"`
	Rejected         uint64 `json:"rejected"`
	Exhausted        uint64 `json:"exhausted"`
	Disconnected     uint64 `json:"disconnected"`
	WriteFailed      uint64 `json:"write_failed"`
	Duplicates       uint64 `json:"duplicates"`
	Unknown          uint64 `json:"unknown"`
	InvalidPositions uint64 `json:"invalid_positions"`
	HighWater        int    `json:"high_water"`
}

func (c *Counters) commit(result Result) {
	switch result.State {
	case Confirmed:
		c.ConfirmedBatches++
		c.ConfirmedRecords += uint64(result.Records)
	case Rejected:
		c.Rejected++
	case Exhausted:
		c.Exhausted++
	case Disconnected:
		c.Disconnected++
	case WriteFailed:
		c.WriteFailed++
	}
}

type resultRing struct {
	entries []Result
	index   map[uint64]int
	next    int
	count   int
}

func newResultRing(size int) resultRing {
	return resultRing{
		entries: make([]Result, size),
		index:   make(map[uint64]int, size),
	}
}

func (ring *resultRing) get(id uint64) *Result {
	position, exists := ring.index[id]
	if !exists {
		return nil
	}
	return &ring.entries[position]
}

func (ring *resultRing) push(value Result) {
	if ring.count == len(ring.entries) {
		delete(ring.index, ring.entries[ring.next].Batch)
	} else {
		ring.count++
	}
	ring.entries[ring.next] = value
	ring.index[value.Batch] = ring.next
	ring.next = (ring.next + 1) % len(ring.entries)
}

func (ring resultRing) tail(limit int) []Result {
	if limit > ring.count {
		limit = ring.count
	}
	out := make([]Result, 0, limit)
	position := (ring.next + len(ring.entries) - limit) % len(ring.entries)
	for len(out) < limit {
		out = append(out, ring.entries[position])
		position = (position + 1) % len(ring.entries)
	}
	return out
}

type Pending struct {
	Batch      uint64    `json:"batch"`
	Stream     string    `json:"stream"`
	First      uint64    `json:"first_seq"`
	Last       uint64    `json:"last_seq"`
	Attempts   int       `json:"attempts"`
	Generation uint64    `json:"generation"`
	Due        time.Time `json:"due"`
	FirstWrite time.Time `json:"first_write"`
}

type View struct {
	Active   int       `json:"active"`
	Bytes    int       `json:"bytes"`
	Counters Counters  `json:"counters"`
	Pending  []Pending `json:"pending,omitempty"`
	Results  []Result  `json:"results,omitempty"`
}

func (l *Ledger) View(detail bool) View {
	out := View{Active: len(l.active), Bytes: l.bytes, Counters: l.counts}
	if !detail {
		return out
	}
	for _, id := range l.sortedIDs() {
		out.Pending = append(out.Pending, *pendingReport(l.active[id]))
	}
	out.Results = l.history.tail(32)
	return out
}
