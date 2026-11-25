package aggregate

import "time"

type ReadyView struct {
	Batch         uint64    `json:"batch"`
	Stream        string    `json:"stream"`
	FirstSequence uint64    `json:"first_seq"`
	LastSequence  uint64    `json:"last_seq"`
	Accepted      time.Time `json:"accepted"`
	Sealed        time.Time `json:"sealed"`
	Generation    uint64    `json:"generation"`
	Records       int       `json:"records"`
	Bytes         int       `json:"bytes"`
	Cause         Cause     `json:"cause"`
	Sendable      bool      `json:"sendable"`
}

// Pressure observes the same stream prefixes that Take would consider.
// A suffix held behind its prefix does not create another blocked stream.
func (a *Accumulator) Pressure(eligible func(Frame) bool) (*ReadyView, int) {
	var oldest *ReadyView
	seen := make(map[string]struct{}, len(a.streams))
	blocked := 0
	for cursor := a.ready.Front(); cursor != nil; cursor = cursor.Next() {
		frame := cursor.Value.(Frame)
		if _, known := seen[frame.Stream]; known {
			continue
		}
		seen[frame.Stream] = struct{}{}
		sendable := eligible(frame)
		if !sendable {
			blocked++
		}
		if oldest == nil {
			oldest = &ReadyView{
				Batch: frame.ID, Stream: frame.Stream, FirstSequence: frame.First(), LastSequence: frame.Last(),
				Accepted: frame.Records[0].Accepted, Sealed: frame.Sealed, Generation: frame.Selection.Generation,
				Records: frame.Count(), Bytes: frame.Bytes, Cause: frame.Cause, Sendable: sendable,
			}
		}
	}
	return oldest, blocked
}

type StreamCounts struct {
	LastAccepted   uint64     `json:"last_accepted"`
	OpenRecords    int        `json:"open_records"`
	ReadyRecords   int        `json:"ready_records"`
	ReadyBytes     int        `json:"ready_bytes"`
	ReadyBatches   int        `json:"ready_batches"`
	OpenGeneration uint64     `json:"open_generation,omitempty"`
	OpenDeadline   *time.Time `json:"open_deadline,omitempty"`
}

type OpenHead struct {
	Stream     string    `json:"stream"`
	Sequence   uint64    `json:"seq"`
	Generation uint64    `json:"generation"`
	Accepted   time.Time `json:"accepted"`
	Deadline   time.Time `json:"deadline"`
}

func (a *Accumulator) OldestOpen() *OpenHead {
	var oldest *OpenHead
	for name, stream := range a.streams {
		batch := stream.batch
		if batch == nil {
			continue
		}
		record := batch.records[0]
		if oldest != nil && (record.Accepted.After(oldest.Accepted) ||
			(record.Accepted.Equal(oldest.Accepted) && name >= oldest.Stream)) {
			continue
		}
		oldest = &OpenHead{
			Stream: name, Sequence: record.Sequence, Generation: batch.selection.Generation,
			Accepted: record.Accepted, Deadline: batch.window.Deadline(),
		}
	}
	return oldest
}

func (a *Accumulator) Progress(name string) (StreamCounts, bool) {
	stream := a.streams[name]
	if stream == nil {
		return StreamCounts{}, false
	}
	view := StreamCounts{
		LastAccepted: stream.last, ReadyRecords: stream.readyRecords,
		ReadyBytes: stream.readyBytes, ReadyBatches: stream.ready,
	}
	if stream.batch != nil {
		view.OpenRecords = len(stream.batch.records)
		view.OpenGeneration = stream.batch.selection.Generation
		deadline := stream.batch.window.Deadline()
		view.OpenDeadline = &deadline
	}
	return view, true
}
