package sample

import (
	"sort"
	"time"
)

// batchHistory bounds how many per-batch diagnostic results are retained. The
// evidence is rebuilt from journal events, so it survives event eviction but
// never grows beyond this many batches.
const batchHistory = 256

// BatchWrites is the socket cost of one write group: the kernel calls made and
// the bytes the kernel accepted. Asked is the frame size that was requested;
// for an incomplete attempt it may exceed Bytes when the connection dropped
// partway through the frame.
type BatchWrites struct {
	Calls int `json:"calls"`
	Bytes int `json:"bytes"`
	Asked int `json:"asked,omitempty"`
}

// BatchAttempt records the real write calls for one attempt of a batch. An
// incomplete attempt stopped partway through its frame, and Bytes is the
// amount that already reached the peer.
type BatchAttempt struct {
	Attempt  int       `json:"attempt"`
	At       time.Time `json:"at"`
	Complete bool      `json:"complete"`
	Calls    int       `json:"calls"`
	Bytes    int       `json:"bytes"`
	Asked    int       `json:"asked,omitempty"`
	Reason   string    `json:"reason,omitempty"`
}

// BatchEvidence is the bounded per-session, per-batch write accounting used by
// the batch evidence endpoint.
type BatchEvidence struct {
	Session    uint64         `json:"session"`
	Batch      uint64         `json:"batch"`
	Stream     string         `json:"stream,omitempty"`
	First      uint64         `json:"first_seq,omitempty"`
	Last       uint64         `json:"last_seq,omitempty"`
	Generation uint64         `json:"generation,omitempty"`
	Attempts   []BatchAttempt `json:"attempts,omitempty"`
	// ReplyWrites accumulates every control response written for this batch,
	// separate from the frame writes in Attempts.
	ReplyWrites BatchWrites `json:"reply_writes"`
	State       string      `json:"state,omitempty"`
	Ended       *time.Time  `json:"ended,omitempty"`
}

// clone copies the evidence so readers never share a mutable attempt slice
// with the writer appending new attempts.
func (evidence BatchEvidence) clone() BatchEvidence {
	evidence.Attempts = append([]BatchAttempt(nil), evidence.Attempts...)
	if evidence.Ended != nil {
		ended := *evidence.Ended
		evidence.Ended = &ended
	}
	return evidence
}

type batchKey struct {
	session, batch uint64
}

// BatchTimeline is the retained evidence for a single batch: the journal
// events that are still retained plus the bounded write evidence that outlives
// journal eviction.
type BatchTimeline struct {
	Session           uint64         `json:"session"`
	Batch             uint64         `json:"batch"`
	Earliest          uint64         `json:"earliest"`
	Latest            uint64         `json:"latest"`
	FirstSendRetained bool           `json:"first_send_retained"`
	TerminalRetained  bool           `json:"terminal_retained"`
	Stream            string         `json:"stream,omitempty"`
	Generation        uint64         `json:"generation,omitempty"`
	First             uint64         `json:"first_seq,omitempty"`
	Last              uint64         `json:"last_seq,omitempty"`
	State             string         `json:"state,omitempty"`
	Ended             *time.Time     `json:"ended,omitempty"`
	Attempts          []BatchAttempt `json:"attempts,omitempty"`
	InitialWrites     BatchWrites    `json:"initial_writes"`
	RetryWrites       BatchWrites    `json:"retry_writes"`
	FailureWrites     BatchWrites    `json:"failure_writes"`
	Writes            BatchWrites    `json:"frame_writes"`
	Reply             *BatchWrites   `json:"reply_writes,omitempty"`
	Events            []Event        `json:"events"`
}

func (c *Collector) timeline(base BatchTimeline, evidence BatchEvidence) BatchTimeline {
	base.Attempts = evidence.sortedAttempts()
	base.InitialWrites, base.RetryWrites, base.FailureWrites = evidence.writes()
	base.Writes = BatchWrites{
		Calls: base.InitialWrites.Calls + base.RetryWrites.Calls + base.FailureWrites.Calls,
		Bytes: base.InitialWrites.Bytes + base.RetryWrites.Bytes + base.FailureWrites.Bytes,
	}
	for _, attempt := range evidence.Attempts {
		if attempt.Attempt == 1 {
			base.FirstSendRetained = true
		}
	}
	if evidence.State != "" {
		base.State = evidence.State
		base.TerminalRetained = true
	}
	if evidence.ReplyWrites.Calls != 0 || evidence.ReplyWrites.Bytes != 0 {
		reply := evidence.ReplyWrites
		base.Reply = &reply
	}
	if evidence.Stream != "" {
		base.Stream = evidence.Stream
	}
	if evidence.Generation != 0 {
		base.Generation = evidence.Generation
	}
	if evidence.First != 0 {
		base.First = evidence.First
	}
	if evidence.Last != 0 {
		base.Last = evidence.Last
	}
	if evidence.Ended != nil {
		ended := *evidence.Ended
		base.Ended = &ended
	}
	return base
}

// BatchTimeline combines the retained journal view for one batch with the
// bounded write evidence. It reports not found only when neither retains the
// batch.
func (c *Collector) BatchTimeline(session, batch uint64) (BatchTimeline, bool) {
	report, retained := c.Journal.BatchTimeline(session, batch)
	if evidence, ok := c.batchEvidence(session, batch); ok {
		report = c.timeline(report, evidence)
		return report, true
	}
	if retained {
		// The evidence ring may have evicted a batch whose journal events
		// survive; derive the same accounting from those events.
		report = c.timeline(report, evidenceFromEvents(report.Events))
	}
	return report, retained
}

func evidenceFromEvents(events []Event) BatchEvidence {
	var evidence BatchEvidence
	for _, event := range events {
		evidence.observe(event)
	}
	return evidence
}

type batchRing struct {
	entries []BatchEvidence
	index   map[batchKey]int
	next    int
	count   int
}

func newBatchRing(size int) batchRing {
	return batchRing{entries: make([]BatchEvidence, size), index: make(map[batchKey]int, size)}
}

func (ring *batchRing) get(session, batch uint64) *BatchEvidence {
	position, exists := ring.index[batchKey{session, batch}]
	if !exists {
		return nil
	}
	return &ring.entries[position]
}

func (ring *batchRing) entry(event Event) *BatchEvidence {
	key := batchKey{event.Session, event.Batch}
	if position, exists := ring.index[key]; exists {
		return &ring.entries[position]
	}
	if ring.count == len(ring.entries) {
		delete(ring.index, batchKey{ring.entries[ring.next].Session, ring.entries[ring.next].Batch})
	} else {
		ring.count++
	}
	position := ring.next
	ring.entries[position] = BatchEvidence{Session: event.Session, Batch: event.Batch}
	ring.index[key] = position
	ring.next = (ring.next + 1) % len(ring.entries)
	return &ring.entries[position]
}

func (ring *batchRing) tail(limit int) []BatchEvidence {
	if limit > ring.count {
		limit = ring.count
	}
	out := make([]BatchEvidence, 0, limit)
	position := (ring.next + len(ring.entries) - limit) % len(ring.entries)
	for len(out) < limit {
		out = append(out, ring.entries[position])
		position = (position + 1) % len(ring.entries)
	}
	return out
}

func (evidence *BatchEvidence) observe(event Event) {
	if evidence.Stream == "" && event.Stream != "" {
		evidence.Stream = event.Stream
	}
	if evidence.Generation == 0 && event.Generation != 0 {
		evidence.Generation = event.Generation
	}
	if evidence.First == 0 && event.First != 0 {
		evidence.First = event.First
	}
	if event.Last != 0 {
		evidence.Last = event.Last
	}
	switch event.Kind {
	case "sent", "frame_write_failure":
		evidence.Attempts = append(evidence.Attempts, BatchAttempt{
			Attempt: event.Attempt, At: event.At,
			Complete: event.Kind == "sent",
			Calls:    event.Calls, Bytes: event.WireBytes, Asked: event.Asked,
			Reason: event.Reason,
		})
	case "receipt":
		evidence.State = event.Reason
		ended := event.At
		evidence.Ended = &ended
		evidence.ReplyWrites = BatchWrites{
			Calls: evidence.ReplyWrites.Calls + event.ReplyWriteCalls,
			Bytes: evidence.ReplyWrites.Bytes + event.ReplyWriteBytes,
			Asked: evidence.ReplyWrites.Asked + event.ReplyAsked,
		}
	case "receipt_reply", "control_write_failure":
		evidence.ReplyWrites = BatchWrites{
			Calls: evidence.ReplyWrites.Calls + event.Calls,
			Bytes: evidence.ReplyWrites.Bytes + event.WireBytes,
			Asked: evidence.ReplyWrites.Asked + event.Asked,
		}
	}
}

func (attempt BatchAttempt) incomplete() bool {
	return !attempt.Complete
}

func (evidence *BatchEvidence) writes() (initial, retries, failures BatchWrites) {
	for _, attempt := range evidence.Attempts {
		target := &retries
		if attempt.Attempt == 1 {
			target = &initial
		}
		if !attempt.Complete {
			target = &failures
		}
		target.Calls += attempt.Calls
		target.Bytes += attempt.Bytes
		target.Asked += attempt.Asked
	}
	return initial, retries, failures
}

func (evidence *BatchEvidence) sortedAttempts() []BatchAttempt {
	out := append([]BatchAttempt(nil), evidence.Attempts...)
	sort.Slice(out, func(left, right int) bool { return out[left].Attempt < out[right].Attempt })
	return out
}
