package receipt

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/schedule"
)

var (
	ErrCapacity   = errors.New("no receipt credit")
	ErrTransition = errors.New("invalid receipt transition")
)

type Limits struct {
	InFlight int
	Bytes    int
	History  int
}

func DefaultLimits() Limits {
	return Limits{InFlight: 32, Bytes: 8 * 1024 * 1024, History: 256}
}

func (limits Limits) Validate() error {
	if limits.InFlight < 1 || limits.InFlight > 4096 {
		return errors.New("in-flight limit must be within 1–4096")
	}
	if limits.Bytes < 32 || limits.Bytes > 128*1024*1024 {
		return errors.New("in-flight byte limit must be within 32 bytes–128 MiB")
	}
	if limits.History < 1 || limits.History > 8192 {
		return errors.New("receipt history length must be within 1–8192")
	}
	return nil
}

type State string

const (
	Confirmed    State = "confirmed"
	Exhausted    State = "exhausted"
	Disconnected State = "disconnected"
	WriteFailed  State = "write_failed"
)

// Rejected is the wire verdict token for a batch settled by a permanent
// downstream refusal. It is intentionally untyped so it can be used where
// either a [State] or an [Outcome] is expected: the durable result state and
// the synchronous receipt outcome both carry the same "rejected" token.
const Rejected = "rejected"

// Typed role aliases for callers that want an explicit State/Outcome type.
const (
	RejectedState            State   = Rejected
	PermanentRejectedState   State   = Rejected
	RejectedOutcome          Outcome = Rejected
	PermanentRejectedOutcome Outcome = Rejected
)

type Outcome string

const (
	Unknown       Outcome = "unknown"
	Duplicate     Outcome = "duplicate"
	Terminal      Outcome = "terminal"
	BadPosition   Outcome = "bad_position"
	Accepted      Outcome = "accepted"
	RetryQueued   Outcome = "retry_queued"
	AlreadyQueued Outcome = "already_queued"
	NoRetry       Outcome = "no_retry"
)

type Delivery struct {
	Frame        aggregate.Frame
	Attempts     int
	FirstWrite   time.Time
	LastWrite    time.Time
	Due          time.Time
	Nacked       bool
	RejectClass  RejectionClass
	RejectReason string
}

func (d Delivery) nextAttempt() int {
	return d.Attempts + 1
}

func (d Delivery) exhausted() bool {
	return d.Attempts > d.Frame.Selection.Profile.MaxRetries
}

type Result struct {
	Batch          uint64         `json:"batch"`
	Stream         string         `json:"stream"`
	First          uint64         `json:"first_seq"`
	Last           uint64         `json:"last_seq"`
	Generation     uint64         `json:"generation"`
	State          State          `json:"state"`
	Attempts       int            `json:"attempts"`
	Ended          time.Time      `json:"ended"`
	FirstWrite     time.Time      `json:"first_write"`
	Records        int            `json:"records"`
	RejectionClass RejectionClass `json:"rejection_class,omitempty"`
	Reason         string         `json:"reason,omitempty"`
}

type Reply struct {
	Outcome Outcome
	Final   *Result
	RetryAt time.Time
}

type Ledger struct {
	limits   Limits
	active   map[uint64]*Delivery
	streams  map[string]uint64
	bytes    int
	history  resultRing
	counts   Counters
	progress map[string]*StreamProgress
}

func New(limits Limits) *Ledger {
	return &Ledger{
		limits:   limits,
		active:   make(map[uint64]*Delivery),
		streams:  make(map[string]uint64),
		history:  newResultRing(limits.History),
		progress: make(map[string]*StreamProgress),
	}
}

func (l *Ledger) CanStart(frame aggregate.Frame) bool {
	if len(l.active) >= l.limits.InFlight || frame.Bytes > l.limits.Bytes-l.bytes {
		return false
	}
	_, busy := l.streams[frame.Stream]
	return !busy
}

func (l *Ledger) Begin(frame aggregate.Frame) error {
	if !l.CanStart(frame) {
		return ErrCapacity
	}
	if frame.ID == 0 || l.active[frame.ID] != nil || l.history.get(frame.ID) != nil {
		return fmt.Errorf("%w: reused batch %d", ErrTransition, frame.ID)
	}
	l.streams[frame.Stream] = frame.ID
	l.active[frame.ID] = &Delivery{Frame: frame}
	l.bytes += frame.Bytes
	if len(l.active) > l.counts.HighWater {
		l.counts.HighWater = len(l.active)
	}
	return nil
}

func (l *Ledger) WriteComplete(id uint64, now time.Time) (time.Time, error) {
	delivery := l.active[id]
	if delivery == nil {
		return time.Time{}, ErrTransition
	}
	delivery.Attempts++
	if delivery.Attempts == 1 {
		delivery.FirstWrite = now
		l.counts.FirstWrites++
	} else {
		l.counts.Retries++
	}
	delivery.LastWrite = now
	delivery.Nacked = false
	timeout := delivery.Frame.Selection.Profile.AckTimeout()
	delivery.Due = schedule.RetryCadence(timeout, 4*timeout).After(now, delivery.Attempts)
	return delivery.Due, nil
}

type Attempt struct {
	Frame  aggregate.Frame
	Number int
}

func (l *Ledger) FirstAttempt(id uint64) (Attempt, error) {
	delivery := l.active[id]
	if delivery == nil || delivery.Attempts != 0 {
		return Attempt{}, ErrTransition
	}
	return Attempt{delivery.Frame, 1}, nil
}

func (l *Ledger) ReadyRetry(id uint64, now time.Time) (Attempt, *Result, bool) {
	delivery := l.active[id]
	if delivery == nil || delivery.Attempts == 0 || delivery.Due.After(now) {
		return Attempt{}, nil, false
	}
	if delivery.exhausted() {
		return Attempt{}, l.finish(delivery, now, Exhausted), false
	}
	return Attempt{delivery.Frame, delivery.nextAttempt()}, nil, true
}

func (l *Ledger) Ack(id, last uint64, now time.Time) Reply {
	delivery := l.active[id]
	if delivery == nil {
		return l.checkHistory(id, last)
	}
	if delivery.Frame.Last() != last || delivery.Attempts == 0 {
		l.counts.InvalidPositions++
		return Reply{Outcome: BadPosition}
	}
	return Reply{Outcome: Accepted, Final: l.finish(delivery, now, Confirmed)}
}

// Nack records a refusal for a batch. With no reason token it is the legacy
// reason-less client behavior and is always retryable: the batch is queued for
// another attempt unless it has already exhausted its retry budget. An optional
// trailing reason is classified with [ClassifyRejection]; a permanent token
// settles the batch immediately as [Rejected].
//
// The variadic reason keeps the original three-argument call shape working for
// older callers while allowing reason-bearing clients.
func (l *Ledger) Nack(id, last uint64, now time.Time, reason ...string) Reply {
	if len(reason) == 0 || reason[0] == "" {
		return l.nackRetry(id, last, now)
	}
	return l.NackWithReason(id, last, reason[0], now)
}

// NackWithReason classifies a nack using a peer-supplied reason token. A
// permanent token settles the batch immediately as [Rejected]; every other
// token (including unrecognized ones) follows the retry path.
func (l *Ledger) NackWithReason(id, last uint64, reason string, now time.Time) Reply {
	return l.NackClassified(id, last, ClassifyRejection(reason), reason, now)
}

// NackClassified applies an explicit rejection class. Permanent refusals are
// settled at once; temporary refusals keep the batch in the retry loop.
func (l *Ledger) NackClassified(id, last uint64, class RejectionClass, reason string, now time.Time) Reply {
	if class == ClassPermanent {
		return l.Reject(id, last, now, reason)
	}
	return l.nackRetry(id, last, now)
}

// Reject permanently settles an active batch as [Rejected]. The batch leaves
// the active set immediately, its retry deadline is canceled by the caller via
// registerFinal, and the retained result answers every later receipt. An
// optional reason token is preserved on the result as evidence.
func (l *Ledger) Reject(id, last uint64, now time.Time, reason ...string) Reply {
	delivery := l.active[id]
	if delivery == nil {
		return l.checkHistory(id, last)
	}
	if delivery.Frame.Last() != last || delivery.Attempts == 0 {
		l.counts.InvalidPositions++
		return Reply{Outcome: BadPosition}
	}
	token := string(ClassPermanent)
	if len(reason) > 0 && reason[0] != "" {
		token = reason[0]
	}
	delivery.RejectClass = ClassPermanent
	delivery.RejectReason = token
	return Reply{Outcome: Rejected, Final: l.finish(delivery, now, Rejected)}
}

// PermanentReject is the no-reason convenience form of [Ledger.Reject].
func (l *Ledger) PermanentReject(id, last uint64, now time.Time) Reply {
	return l.Reject(id, last, now)
}

// PermanentNack is an alias for [Ledger.PermanentReject] for callers that
// think of the classification as a nack variant.
func (l *Ledger) PermanentNack(id, last uint64, now time.Time) Reply {
	return l.PermanentReject(id, last, now)
}

func (l *Ledger) nackRetry(id, last uint64, now time.Time) Reply {
	delivery := l.active[id]
	if delivery == nil {
		return l.checkHistory(id, last)
	}
	if delivery.Frame.Last() != last || delivery.Attempts == 0 {
		l.counts.InvalidPositions++
		return Reply{Outcome: BadPosition}
	}
	if delivery.Nacked {
		return Reply{Outcome: AlreadyQueued, RetryAt: delivery.Due}
	}
	if delivery.exhausted() {
		return Reply{Outcome: NoRetry, Final: l.finish(delivery, now, Exhausted)}
	}
	delivery.Nacked = true
	delivery.Due = now
	return Reply{Outcome: RetryQueued, RetryAt: now}
}

func (l *Ledger) checkHistory(id, last uint64) Reply {
	past := l.history.get(id)
	if past == nil {
		l.counts.Unknown++
		return Reply{Outcome: Unknown}
	}
	if past.Last != last {
		l.counts.InvalidPositions++
		return Reply{Outcome: BadPosition}
	}
	copyOfResult := *past
	if past.State == Confirmed {
		l.counts.Duplicates++
		return Reply{Outcome: Duplicate, Final: &copyOfResult}
	}
	return Reply{Outcome: Terminal, Final: &copyOfResult}
}

func (l *Ledger) FailWrite(id uint64, now time.Time) *Result {
	if delivery := l.active[id]; delivery != nil {
		return l.finish(delivery, now, WriteFailed)
	}
	return nil
}

func (l *Ledger) finish(delivery *Delivery, now time.Time, state State) *Result {
	frame := delivery.Frame
	result := Result{
		Batch: frame.ID, Stream: frame.Stream, First: frame.First(), Last: frame.Last(),
		Generation: frame.Selection.Generation, State: state, Attempts: delivery.Attempts, Ended: now,
		FirstWrite: delivery.FirstWrite, Records: frame.Count(),
		RejectionClass: delivery.RejectClass, Reason: delivery.RejectReason,
	}
	delete(l.active, frame.ID)
	delete(l.streams, frame.Stream)
	l.bytes -= frame.Bytes
	l.history.push(result)
	l.counts.commit(result)
	l.recordProgress(result)
	return &result
}

func (l *Ledger) Disconnect(now time.Time) []Result {
	batches := l.sortedIDs()
	results := make([]Result, 0, len(batches))
	for _, id := range batches {
		results = append(results, *l.finish(l.active[id], now, Disconnected))
	}
	return results
}

func (l *Ledger) sortedIDs() []uint64 {
	batches := make([]uint64, 0, len(l.active))
	for id := range l.active {
		batches = append(batches, id)
	}
	sort.Slice(batches, func(i, j int) bool { return batches[i] < batches[j] })
	return batches
}
