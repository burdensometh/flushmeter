package sample

import (
	"sort"
	"sync"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/receipt"
)

type CloseReason string

const (
	NormalClose    CloseReason = "normal"
	Shutdown       CloseReason = "shutdown"
	PeerLost       CloseReason = "peer_lost"
	WriteError     CloseReason = "write_error"
	ProtocolError  CloseReason = "protocol"
	HandshakeError CloseReason = "handshake"
	InternalError  CloseReason = "internal"
)

const (
	closedHistory = 128
	streamLimit   = 128
)

type Totals struct {
	Opened               uint64 `json:"opened"`
	Active               uint64 `json:"active"`
	Closed               uint64 `json:"closed"`
	Lost                 uint64 `json:"lost"`
	RejectedConnections  uint64 `json:"rejected_connections"`
	AcceptedRecords      uint64 `json:"accepted_records"`
	RejectedRecords      uint64 `json:"rejected_records"`
	SealedBatches        uint64 `json:"sealed_batches"`
	SealedRecords        uint64 `json:"sealed_records"`
	SentBatches          uint64 `json:"sent_batches"`
	SentRecords          uint64 `json:"sent_records"`
	RetryWrites          uint64 `json:"retry_writes"`
	ConfirmedRecords     uint64 `json:"confirmed_records"`
	ExhaustedBatches     uint64 `json:"exhausted_batches"`
	AbandonedBatches     uint64 `json:"abandoned_batches"`
	DroppedQueuedRecords uint64 `json:"dropped_queued_records"`
	PolicyUpdates        uint64 `json:"policy_updates"`
}

type Latencies struct {
	BatchHead Distribution `json:"batch_head"`
	Record    Distribution `json:"record"`
	Scheduler Distribution `json:"scheduler"`
	Ack       Distribution `json:"ack"`
}

type series struct {
	head      histogram
	record    histogram
	scheduler histogram
	ack       histogram
}

func (s series) report(detail bool) Latencies {
	return Latencies{s.head.report(detail), s.record.report(detail), s.scheduler.report(detail), s.ack.report(detail)}
}

type StreamReport struct {
	Stream           string       `json:"stream"`
	InitialBatches   uint64       `json:"initial_batches"`
	InitialRecords   uint64       `json:"initial_records"`
	Retries          uint64       `json:"retries"`
	ConfirmedRecords uint64       `json:"confirmed_records"`
	BatchHead        Distribution `json:"batch_head"`
	Record           Distribution `json:"record"`
}

type streamSeries struct {
	initial   uint64
	records   uint64
	retries   uint64
	confirmed uint64
	head      histogram
	record    histogram
}

type Session struct {
	ID          uint64      `json:"id"`
	Label       string      `json:"label"`
	Peer        string      `json:"peer"`
	Opened      time.Time   `json:"opened"`
	Closed      *time.Time  `json:"closed,omitempty"`
	CloseReason CloseReason `json:"close_reason,omitempty"`
}

type sessionData struct {
	state     Session
	io        [laneCount]IOCounts
	totals    Totals
	latency   series
	streams   map[string]*streamSeries
	untracked uint64
}

func (s *sessionData) stream(name string) *streamSeries {
	if series := s.streams[name]; series != nil {
		return series
	}
	if len(s.streams) >= streamLimit {
		return nil
	}
	series := &streamSeries{}
	s.streams[name] = series
	return series
}

type Collector struct {
	mu         sync.RWMutex
	pid        int
	started    time.Time
	totals     Totals
	io         [laneCount]IOCounts
	latency    series
	closing    map[CloseReason]uint64
	sessions   map[uint64]*sessionData
	closedIDs  [closedHistory]uint64
	closedNext int
	Journal    *Journal

	batchMu sync.Mutex
	batches batchRing
}

func New(pid int, started time.Time, capacity int) *Collector {
	return &Collector{
		pid: pid, started: started, closing: make(map[CloseReason]uint64),
		sessions: make(map[uint64]*sessionData), Journal: NewJournal(capacity),
		batches: newBatchRing(batchHistory),
	}
}

// Note appends a lifecycle event to the journal and folds batch-scoped events
// into the bounded write-evidence ring.
func (c *Collector) Note(event Event) {
	c.batchMu.Lock()
	if event.Session != 0 && event.Batch != 0 {
		c.batches.entry(event).observe(event)
	}
	c.Journal.Append(event)
	c.batchMu.Unlock()
}

func (c *Collector) batchEvidence(session, batch uint64) (BatchEvidence, bool) {
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	evidence := c.batches.get(session, batch)
	if evidence == nil {
		return BatchEvidence{}, false
	}
	return evidence.clone(), true
}

func (c *Collector) recentBatches(session uint64, limit int) []BatchEvidence {
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	ordered := c.batches.tail(len(c.batches.entries))
	out := make([]BatchEvidence, 0, limit)
	for index := len(ordered) - 1; index >= 0 && len(out) < limit; index-- {
		evidence := ordered[index]
		if session != 0 && evidence.Session != session {
			continue
		}
		out = append(out, evidence.clone())
	}
	return out
}

func (c *Collector) Open(id uint64, peer string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sessions[id] = &sessionData{
		state:   Session{ID: id, Peer: peer, Opened: now},
		streams: make(map[string]*streamSeries), totals: Totals{Opened: 1, Active: 1},
	}
	c.totals.Opened++
	c.totals.Active++
	c.Note(Event{At: now, Kind: "connected", Session: id})
}

func (c *Collector) Label(id uint64, label string, now time.Time, generation uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if session := c.sessions[id]; session != nil {
		session.state.Label = label
		c.Note(Event{At: now, Kind: "identified", Session: id, Generation: generation})
	}
}

func (c *Collector) Close(id uint64, now time.Time, reason CloseReason, dropped int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	session := c.sessions[id]
	if session == nil || session.state.Closed != nil {
		return
	}
	previous := c.closedIDs[c.closedNext]
	if previous != 0 {
		delete(c.sessions, previous)
	}
	c.closedIDs[c.closedNext] = id
	c.closedNext = (c.closedNext + 1) % closedHistory
	session.state.Closed = &now
	session.state.CloseReason = reason
	session.totals.Active--
	session.totals.Closed++
	c.totals.Active--
	c.totals.Closed++
	c.closing[reason]++
	if reason == PeerLost || reason == WriteError {
		c.totals.Lost++
		session.totals.Lost++
	}
	c.totals.DroppedQueuedRecords += uint64(dropped)
	session.totals.DroppedQueuedRecords += uint64(dropped)
	// Only active connections can supply detailed per-stream statistics.
	session.streams = nil
	c.Note(Event{At: now, Kind: "closed", Session: id, Reason: string(reason), Records: dropped})
}

func (c *Collector) RefusedConnection(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.RejectedConnections++
	c.Note(Event{At: now, Kind: "connection_refused", Reason: "connection_limit"})
}

func (c *Collector) IO(id uint64, call IOCall) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.io[call.Lane].record(call)
	if session := c.sessions[id]; session != nil {
		session.io[call.Lane].record(call)
	}
}

func (c *Collector) Accepted(id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.AcceptedRecords++
	if session := c.sessions[id]; session != nil {
		session.totals.AcceptedRecords++
	}
}

func (c *Collector) Rejected(id uint64, stream, reason string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.RejectedRecords++
	if session := c.sessions[id]; session != nil {
		session.totals.RejectedRecords++
	}
	c.Note(Event{At: now, Kind: "input_rejected", Session: id, Stream: stream, Reason: reason})
}

func (c *Collector) Sealed(id uint64, change aggregate.Mutation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.SealedBatches += uint64(change.SealedBatches)
	c.totals.SealedRecords += uint64(change.SealedRecords)
	if session := c.sessions[id]; session != nil {
		session.totals.SealedBatches += uint64(change.SealedBatches)
		session.totals.SealedRecords += uint64(change.SealedRecords)
	}
}

func (c *Collector) Sent(id uint64, attempt receipt.Attempt, now time.Time, stats WriteStats) {
	c.mu.Lock()
	defer c.mu.Unlock()
	frame := attempt.Frame
	session := c.sessions[id]
	if attempt.Number == 1 {
		recordInitial(&c.totals, &c.latency, frame, now)
		if session != nil {
			recordInitial(&session.totals, &session.latency, frame, now)
			if series := session.stream(frame.Stream); series != nil {
				series.initial++
				series.records += uint64(frame.Count())
				series.head.add(frame.HeadAge(now))
				for _, record := range frame.Records {
					series.record.add(now.Sub(record.Accepted))
				}
			} else {
				session.untracked += uint64(frame.Count())
			}
		}
	} else {
		c.totals.RetryWrites++
		if session != nil {
			session.totals.RetryWrites++
			if series := session.stream(frame.Stream); series != nil {
				series.retries++
			}
		}
	}
	c.Note(Event{
		At: now, Kind: "sent", Session: id, Stream: frame.Stream, Batch: frame.ID,
		First: frame.First(), Last: frame.Last(), Generation: frame.Selection.Generation,
		Attempt: attempt.Number, Records: frame.Count(), Reason: string(frame.Cause),
		HeadUS: frame.HeadAge(now).Microseconds(),
		Calls:  stats.Calls, WireBytes: stats.Bytes, Asked: stats.Asked,
	})
}

func recordInitial(totals *Totals, latency *series, frame aggregate.Frame, now time.Time) {
	totals.SentBatches++
	totals.SentRecords += uint64(frame.Count())
	latency.head.add(frame.HeadAge(now))
	for _, record := range frame.Records {
		latency.record.add(now.Sub(record.Accepted))
	}
}

func (c *Collector) Final(id uint64, result receipt.Result, reply WriteStats) {
	c.mu.Lock()
	defer c.mu.Unlock()
	recordFinal(&c.totals, &c.latency, result)
	if session := c.sessions[id]; session != nil {
		recordFinal(&session.totals, &session.latency, result)
		if series := session.streams[result.Stream]; series != nil && result.State == receipt.Confirmed {
			series.confirmed += uint64(result.Records)
		}
	}
	c.Note(Event{
		At: result.Ended, Kind: "receipt", Session: id, Stream: result.Stream, Batch: result.Batch,
		First: result.First, Last: result.Last, Generation: result.Generation,
		Attempt: result.Attempts, Records: result.Records, Reason: string(result.State),
		Calls: result.Writes.Calls, WireBytes: result.Writes.Bytes,
		InitialWriteCalls: result.Writes.InitialWriteCalls, InitialWriteBytes: result.Writes.InitialWriteBytes,
		RetryWriteCalls: result.Writes.RetryWriteCalls, RetryWriteBytes: result.Writes.RetryWriteBytes,
		FailureWriteCalls: result.Writes.FailureWriteCalls, FailureWriteBytes: result.Writes.FailureWriteBytes,
		ReplyWriteCalls: reply.Calls, ReplyWriteBytes: reply.Bytes, ReplyAsked: reply.Asked,
	})
}

func recordFinal(totals *Totals, latency *series, result receipt.Result) {
	switch result.State {
	case receipt.Confirmed:
		totals.ConfirmedRecords += uint64(result.Records)
		latency.ack.add(result.Ended.Sub(result.FirstWrite))
	case receipt.Exhausted:
		totals.ExhaustedBatches++
	default:
		totals.AbandonedBatches++
	}
}

func (c *Collector) Scheduled(id uint64, deadline, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delay := now.Sub(deadline)
	c.latency.scheduler.add(delay)
	if session := c.sessions[id]; session != nil {
		session.latency.scheduler.add(delay)
	}
}

func (c *Collector) Commit(generation uint64, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.PolicyUpdates++
	c.Note(Event{Kind: "policy_committed", At: now, Generation: generation})
}

func (c *Collector) Applied(id, generation uint64, now time.Time) {
	c.Note(Event{Kind: "policy_observed", At: now, Session: id, Generation: generation})
}

type Report struct {
	PID              int                    `json:"pid"`
	Started          time.Time              `json:"started"`
	At               time.Time              `json:"at"`
	Session          *Session               `json:"session,omitempty"`
	Totals           Totals                 `json:"totals"`
	IO               IOView                 `json:"io"`
	Latency          Latencies              `json:"latency"`
	CloseReasons     map[CloseReason]uint64 `json:"close_reasons,omitempty"`
	Stream           *StreamReport          `json:"stream,omitempty"`
	UntrackedRecords uint64                 `json:"untracked_records,omitempty"`
}

func (c *Collector) Report(now time.Time, id uint64, name string, detail bool) (Report, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	view := Report{PID: c.pid, Started: c.started, At: now}
	if id == 0 {
		view.Totals = c.totals
		view.IO = ioView(c.io)
		view.Latency = c.latency.report(detail)
		view.CloseReasons = make(map[CloseReason]uint64, len(c.closing))
		for reason, count := range c.closing {
			view.CloseReasons[reason] = count
		}
		return view, true
	}
	session := c.sessions[id]
	if session == nil {
		return Report{}, false
	}
	state := session.state
	view.Session = &state
	view.Totals = session.totals
	view.IO = ioView(session.io)
	view.Latency = session.latency.report(detail)
	view.UntrackedRecords = session.untracked
	if name != "" {
		series := session.streams[name]
		if series == nil {
			return Report{}, false
		}
		view.Stream = &StreamReport{
			Stream: name, InitialBatches: series.initial, InitialRecords: series.records, Retries: series.retries,
			ConfirmedRecords: series.confirmed, BatchHead: series.head.report(detail), Record: series.record.report(detail),
		}
	}
	return view, true
}

func (c *Collector) Sessions(activeOnly bool) []Session {
	c.mu.RLock()
	defer c.mu.RUnlock()
	sessions := make([]Session, 0, len(c.sessions))
	for _, session := range c.sessions {
		if activeOnly && session.state.Closed != nil {
			continue
		}
		sessions = append(sessions, session.state)
	}
	sort.Slice(sessions, func(i, j int) bool { return sessions[i].ID < sessions[j].ID })
	return sessions
}
