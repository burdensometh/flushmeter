package aggregate

import (
	"container/list"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"flushmeter/internal/policy"
)

type Accumulator struct {
	limits    Limits
	streams   map[string]*streamState
	ready     list.List
	nextBatch uint64
	counts    Counts
	wireSize  WireSizer
}

func New(limits Limits) *Accumulator {
	return &Accumulator{
		limits:   limits,
		streams:  make(map[string]*streamState),
		wireSize: wireSizeJSON,
	}
}

// NewWithWireSizer installs the exact on-wire frame sizer used for budget
// packing. The transport passes the encoder that marshals the real data
// Message, so packing accounts for the same bytes the socket writes.
func NewWithWireSizer(limits Limits, sizer WireSizer) *Accumulator {
	a := New(limits)
	if sizer != nil {
		a.wireSize = sizer
	}
	return a
}

func (a *Accumulator) Accept(now time.Time, name string, seq uint64, payload string, selection policy.Selection) (Mutation, error) {
	change := Mutation{Stream: name}
	stream, err := a.checkInput(name, seq, payload)
	if err != nil {
		return change, err
	}
	size := len(payload) + recordCost
	if a.counts.Records() == a.limits.Records || size > a.limits.Bytes-a.counts.Bytes() {
		return change, &InputError{Code: CodeQueueFull, Detail: "session queue is full", Expected: seq}
	}

	// A single record must fit inside one wire frame under the stream's
	// active frame budget. This gate runs before any state mutation: the
	// sequence is not advanced and no batch is created or sealed, so the
	// caller can resubmit a compliant record with the same sequence.
	record := Record{Sequence: seq, Payload: payload}
	nextID := a.nextBatch + 1
	if bound := a.loneRecordWireBound(name, selection, record, nextID); bound > selection.Profile.BatchBytes {
		return change, &InputError{
			Code:     CodeFrameLimit,
			Detail:   fmt.Sprintf("record frame is %d wire bytes including markers and newline; the active frame budget is %d bytes", bound, selection.Profile.BatchBytes),
			Expected: seq,
		}
	}

	if stream == nil {
		stream = &streamState{name: name}
		a.streams[name] = stream
	}

	if stream.batch != nil {
		batch := stream.batch
		switch {
		case !batch.window.Deadline().After(now):
			change.sealed(a.seal(now, stream, CauseDeadline))
		case a.groupOverWireBudget(batch, name, Record{Sequence: seq, Payload: payload, Accepted: now}):
			// The candidate would make the exact on-wire frame exceed the
			// captured batch budget; seal the prefix and start a new batch
			// with this record. The split pieces keep contiguous sequences
			// and advance in stream order.
			change.sealed(a.seal(now, stream, CauseSize))
		}
	}
	if stream.batch == nil {
		stream.batch = newBatch(a.nextBatch+1, now, selection)
		a.nextBatch++
		a.counts.OpenBatches++
	}

	stream.last = seq
	stream.batch.add(now, seq, payload, size)
	change.Accepted = true
	a.counts.OpenRecords++
	a.counts.OpenBytes += size
	if stream.batch.full() || a.batchAtWireBudget(stream.batch, name) {
		change.sealed(a.seal(now, stream, CauseSize))
	} else {
		change.Deadline = stream.batch.window.Deadline()
	}
	return change, nil
}

// groupOverWireBudget reports whether appending candidate to batch would push
// the conservative exact wire upper bound past the batch's frame budget.
func (a *Accumulator) groupOverWireBudget(batch *openBatch, name string, candidate Record) bool {
	records := make([]Record, 0, len(batch.records)+1)
	records = append(records, batch.records...)
	records = append(records, candidate)
	return a.wireUpperBound(batch, name, records) > batch.selection.Profile.BatchBytes
}

// batchAtWireBudget reports whether the current group already reaches its
// wire budget under the conservative upper bound, so it can be sealed now.
func (a *Accumulator) batchAtWireBudget(batch *openBatch, name string) bool {
	return a.wireUpperBound(batch, name, batch.records) >= batch.selection.Profile.BatchBytes
}

func (a *Accumulator) checkInput(name string, seq uint64, payload string) (*streamState, error) {
	if !policy.ValidName(name) {
		return nil, &InputError{Code: CodeStream, Detail: "invalid stream name"}
	}
	if len(payload) > MaxPayload || !utf8.ValidString(payload) {
		return nil, &InputError{Code: CodePayload, Detail: "payload is not valid UTF-8 or exceeds the record limit"}
	}
	stream := a.streams[name]
	if stream == nil {
		if seq != 1 {
			return nil, &InputError{Code: CodeSequence, Detail: "new stream must start at sequence 1", Expected: 1}
		}
		if len(a.streams) >= a.limits.Streams {
			return nil, &InputError{Code: CodeStreamLimit, Detail: "session stream limit reached"}
		}
		return nil, nil
	}
	return stream, stream.checkSequence(seq)
}

func (a *Accumulator) Expire(now time.Time, name string) Mutation {
	change := Mutation{Stream: name}
	stream := a.streams[name]
	if stream == nil || stream.batch == nil {
		return change
	}
	change.Deadline = stream.batch.window.Deadline()
	if !change.Deadline.After(now) {
		change.sealed(a.seal(now, stream, CauseDeadline))
		change.Deadline = time.Time{}
	}
	return change
}

func (a *Accumulator) Flush(now time.Time, name string, cause Cause) Mutation {
	change := Mutation{Stream: name}
	stream := a.streams[name]
	if stream != nil && stream.batch != nil {
		change.sealed(a.seal(now, stream, cause))
	}
	return change
}

func (a *Accumulator) FlushAll(now time.Time, cause Cause) []Mutation {
	var names []string
	for name, stream := range a.streams {
		if stream.batch != nil {
			names = append(names, name)
		}
	}
	sort.Slice(names, func(i, j int) bool {
		left := a.streams[names[i]].batch.records[0].Accepted
		right := a.streams[names[j]].batch.records[0].Accepted
		if left.Equal(right) {
			return names[i] < names[j]
		}
		return left.Before(right)
	})
	changes := make([]Mutation, 0, len(names))
	for _, name := range names {
		changes = append(changes, a.Flush(now, name, cause))
	}
	return changes
}

func (a *Accumulator) seal(now time.Time, stream *streamState, cause Cause) Frame {
	batch := stream.batch
	frame := Frame{ID: batch.id, Stream: stream.name, Records: batch.records, Selection: batch.selection, Sealed: now, Cause: cause, Bytes: batch.bytes}
	stream.batch = nil
	stream.ready++
	stream.readyRecords += frame.Count()
	stream.readyBytes += frame.Bytes
	a.ready.PushBack(frame)
	a.counts.OpenBatches--
	a.counts.OpenRecords -= frame.Count()
	a.counts.OpenBytes -= frame.Bytes
	a.counts.ReadyBatches++
	a.counts.ReadyRecords += frame.Count()
	a.counts.ReadyBytes += frame.Bytes
	return frame
}

// Take considers the oldest ready frame of each stream. A blocked prefix
// prevents its own suffix from taking a free slot meant for another stream.
func (a *Accumulator) Take(eligible func(Frame) bool) (Frame, bool) {
	skipped := make(map[string]struct{})
	for elem := a.ready.Front(); elem != nil; elem = elem.Next() {
		frame := elem.Value.(Frame)
		if _, skip := skipped[frame.Stream]; skip {
			continue
		}
		if !eligible(frame) {
			skipped[frame.Stream] = struct{}{}
			continue
		}
		a.ready.Remove(elem)
		stream := a.streams[frame.Stream]
		stream.ready--
		stream.readyRecords -= frame.Count()
		stream.readyBytes -= frame.Bytes
		a.counts.ReadyBatches--
		a.counts.ReadyRecords -= frame.Count()
		a.counts.ReadyBytes -= frame.Bytes
		return frame, true
	}
	return Frame{}, false
}

func (a *Accumulator) Counts() Counts {
	return a.counts
}

type OpenView struct {
	FirstSequence uint64    `json:"first_seq"`
	LastSequence  uint64    `json:"last_seq"`
	Records       int       `json:"records"`
	Bytes         int       `json:"bytes"`
	Generation    uint64    `json:"generation"`
	Prefix        string    `json:"prefix,omitempty"`
	Deadline      time.Time `json:"deadline"`
	Accepted      time.Time `json:"accepted"`
	LastInput     time.Time `json:"last_input"`
}

type StreamView struct {
	Name         string    `json:"name"`
	LastAccepted uint64    `json:"last_accepted"`
	Open         *OpenView `json:"open,omitempty"`
	Ready        int       `json:"ready"`
	ReadyRecords int       `json:"ready_records"`
	ReadyBytes   int       `json:"ready_bytes"`
}

func (a *Accumulator) Streams() []StreamView {
	out := make([]StreamView, 0, len(a.streams))
	for _, stream := range a.streams {
		view := StreamView{
			Name: stream.name, LastAccepted: stream.last, Ready: stream.ready,
			ReadyRecords: stream.readyRecords, ReadyBytes: stream.readyBytes,
		}
		if batch := stream.batch; batch != nil {
			timing := batch.window.View()
			view.Open = &OpenView{
				FirstSequence: batch.records[0].Sequence,
				LastSequence:  batch.records[len(batch.records)-1].Sequence,
				Records:       len(batch.records), Bytes: batch.bytes,
				Generation: batch.selection.Generation, Prefix: batch.selection.Prefix,
				Deadline: timing.Deadline, Accepted: timing.First, LastInput: timing.Last,
			}
		}
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
