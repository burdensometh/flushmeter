package aggregate

import (
	"errors"
	"fmt"
	"time"

	"flushmeter/internal/policy"
	"flushmeter/internal/schedule"
)

const MaxPayload = 128 * 1024
const recordCost = 32

type Limits struct {
	Streams int
	Records int
	Bytes   int
}

func DefaultLimits() Limits {
	return Limits{Streams: 128, Records: 2048, Bytes: 8 * 1024 * 1024}
}

func (limits Limits) Validate() error {
	if limits.Streams < 1 || limits.Streams > 4096 {
		return errors.New("stream limit must be within 1–4096")
	}
	if limits.Records < 1 || limits.Records > 65536 {
		return errors.New("record limit must be within 1–65536")
	}
	if limits.Bytes < recordCost || limits.Bytes > 128*1024*1024 {
		return errors.New("payload budget must be within 32 bytes–128 MiB")
	}
	return nil
}

// Input error codes returned by the accumulator and surfaced as protocol
// error messages. A rejection never advances the stream sequence.
const (
	CodeSequence          = "sequence"
	CodeSequenceExhausted = "sequence_exhausted"
	CodeQueueFull         = "queue_full"
	CodeStream            = "stream"
	CodeStreamLimit       = "stream_limit"
	CodePayload           = "payload"
	// CodeFrameLimit marks a record whose own data frame would exceed the
	// stream's configured wire-byte frame budget.
	CodeFrameLimit = "frame_limit"
)

type InputError struct {
	Code     string
	Detail   string
	Expected uint64
}

func (e *InputError) Error() string {
	return e.Detail
}

type Record struct {
	Sequence uint64    `json:"seq"`
	Payload  string    `json:"payload"`
	Accepted time.Time `json:"-"`
}

type Cause string

const (
	CauseDeadline Cause = "deadline"
	CauseSize     Cause = "size"
	CauseManual   Cause = "manual"
	CauseDrain    Cause = "drain"
)

type Frame struct {
	ID        uint64
	Stream    string
	Records   []Record
	Selection policy.Selection
	Sealed    time.Time
	Cause     Cause
	Bytes     int
}

func (f Frame) First() uint64 {
	return f.Records[0].Sequence
}

func (f Frame) Last() uint64 {
	return f.Records[len(f.Records)-1].Sequence
}

func (f Frame) HeadAge(now time.Time) time.Duration {
	return now.Sub(f.Records[0].Accepted)
}

func (f Frame) Count() int {
	return len(f.Records)
}

type openBatch struct {
	id        uint64
	selection policy.Selection
	window    schedule.Window
	records   []Record
	bytes     int
}

func newBatch(id uint64, now time.Time, selection policy.Selection) *openBatch {
	profile := selection.Profile
	return &openBatch{
		id:        id,
		selection: selection,
		window:    schedule.Open(now, profile.WindowDuration(), profile.AgeLimit(), profile.Mode == policy.Deadline),
	}
}

func (batch *openBatch) add(now time.Time, seq uint64, payload string, bytes int) {
	batch.records = append(batch.records, Record{seq, payload, now})
	batch.bytes += bytes
	batch.window.Touch(now)
}

func (batch *openBatch) full() bool {
	profile := batch.selection.Profile
	return len(batch.records) >= profile.BatchRecords || batch.bytes >= profile.BatchBytes
}

type streamState struct {
	name         string
	last         uint64
	batch        *openBatch
	ready        int
	readyRecords int
	readyBytes   int
}

func (s *streamState) checkSequence(seq uint64) error {
	if s.last == ^uint64(0) {
		return &InputError{Code: CodeSequenceExhausted, Detail: "stream sequence is exhausted"}
	}
	expected := s.last + 1
	if seq != expected {
		return &InputError{Code: CodeSequence, Detail: fmt.Sprintf("expected sequence %d", expected), Expected: expected}
	}
	return nil
}

type Mutation struct {
	Stream        string
	Deadline      time.Time
	SealedRecords int
	SealedBatches int
	Accepted      bool
}

func (mutation *Mutation) sealed(frame Frame) {
	mutation.SealedBatches++
	mutation.SealedRecords += frame.Count()
}

type Counts struct {
	OpenBatches  int `json:"open_batches"`
	OpenRecords  int `json:"open_records"`
	OpenBytes    int `json:"open_bytes"`
	ReadyBatches int `json:"ready_batches"`
	ReadyRecords int `json:"ready_records"`
	ReadyBytes   int `json:"ready_bytes"`
}

func (c Counts) Records() int {
	return c.OpenRecords + c.ReadyRecords
}

func (c Counts) Bytes() int {
	return c.OpenBytes + c.ReadyBytes
}
