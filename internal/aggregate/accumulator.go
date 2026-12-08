package aggregate

import (
	"container/list"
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
}

func New(limits Limits) *Accumulator {
	return &Accumulator{limits: limits, streams: make(map[string]*streamState)}
}

func (a *Accumulator) Accept(now time.Time, name string, seq uint64, payload string, selection policy.Selection) (Mutation, error) {
	change := Mutation{Stream: name}
	stream, err := a.checkInput(name, seq, payload)
	if err != nil {
		return change, err
	}
	size := len(payload) + recordCost
	if a.counts.Records() == a.limits.Records || size > a.limits.Bytes-a.counts.Bytes() {
		return change, &InputError{Code: "queue_full", Detail: "session queue is full", Expected: seq}
	}
	if stream == nil {
		stream = &streamState{name: name}
		a.streams[name] = stream
	}

	if stream.batch != nil {
		switch {
		case !stream.batch.window.Deadline().After(now):
			change.sealed(a.seal(now, stream, CauseDeadline))
		case stream.batch.wouldExceed(size):
			change.sealed(a.seal(now, stream, CauseSize))
		}
	}
	if stream.batch == nil {
		stream.batch = newBatch(now, selection)
		a.counts.OpenBatches++
	}

	stream.last = seq
	stream.batch.add(now, seq, payload, size)
	change.Accepted = true
	a.counts.OpenRecords++
	a.counts.OpenBytes += size
	if stream.batch.full() {
		change.sealed(a.seal(now, stream, CauseSize))
	} else {
		change.Deadline = stream.batch.window.Deadline()
	}
	return change, nil
}

func (a *Accumulator) checkInput(name string, seq uint64, payload string) (*streamState, error) {
	if !policy.ValidName(name) {
		return nil, &InputError{Code: "stream", Detail: "invalid stream name"}
	}
	if len(payload) > MaxPayload || !utf8.ValidString(payload) {
		return nil, &InputError{Code: "payload", Detail: "payload is not valid UTF-8 or exceeds the record limit"}
	}
	stream := a.streams[name]
	if stream == nil {
		if seq != 1 {
			return nil, &InputError{Code: "sequence", Detail: "new stream must start at sequence 1", Expected: 1}
		}
		if len(a.streams) >= a.limits.Streams {
			return nil, &InputError{Code: "stream_limit", Detail: "session stream limit reached"}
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

// RetuneAll re-resolves every still-open batch against a freshly observed
// policy snapshot. Open batches adopt the new timing and size profile in
// place instead of waiting out the window captured when they opened; ready
// and in-flight batches are untouched because their rule is already sealed.
// Each returned mutation carries the stream's re-based flush deadline,
// which may already be at or before now when the new window has elapsed.
func (a *Accumulator) RetuneAll(now time.Time, resolve func(string) policy.Selection) []Mutation {
	names := make([]string, 0, len(a.streams))
	for name, stream := range a.streams {
		if stream.batch != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	changes := make([]Mutation, 0, len(names))
	for _, name := range names {
		stream := a.streams[name]
		batch := stream.batch
		selection := resolve(name)
		if batch.selection.Generation != selection.Generation || batch.selection.Profile != selection.Profile ||
			batch.selection.Prefix != selection.Prefix {
			batch.retune(now, selection)
		}
		change := Mutation{Stream: name, Deadline: batch.window.Deadline()}
		changes = append(changes, change)
	}
	return changes
}

func (a *Accumulator) seal(now time.Time, stream *streamState, cause Cause) Frame {
	batch := stream.batch
	a.nextBatch++
	frame := Frame{a.nextBatch, stream.name, batch.records, batch.selection, now, cause, batch.bytes}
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
