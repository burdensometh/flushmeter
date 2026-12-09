package transport

import (
	"errors"
	"io"
	"sync"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
	"flushmeter/internal/sample"
	"flushmeter/internal/schedule"
)

type input struct {
	command  Command
	err      error
	terminal bool
}

type inspection struct {
	detail   bool
	result   chan RuntimeView
	canceled <-chan struct{}
}

type RuntimeView struct {
	Session              uint64                 `json:"session"`
	Label                string                 `json:"label,omitempty"`
	Generation           uint64                 `json:"generation"`
	Draining             bool                   `json:"draining"`
	DrainDeadline        *time.Time             `json:"drain_deadline,omitempty"`
	HalfClose            HalfCloseView          `json:"half_close_drain"`
	HalfCloseArmed       bool                   `json:"half_close_armed,omitempty"`
	HalfCloseActive      bool                   `json:"half_close_active,omitempty"`
	HalfCloseDeadline    *time.Time             `json:"half_close_deadline,omitempty"`
	Queue                aggregate.Counts       `json:"queue"`
	Streams              []aggregate.StreamView `json:"streams,omitempty"`
	Deadlines            schedule.QueueView     `json:"deadlines"`
	SchedulerLag         schedule.LagView       `json:"scheduler_lag"`
	Receipt              receipt.View           `json:"receipt"`
	Socket               *SocketView            `json:"socket,omitempty"`
	OldestReady          *aggregate.ReadyView   `json:"oldest_ready,omitempty"`
	OldestOpen           *aggregate.OpenHead    `json:"oldest_open,omitempty"`
	CreditBlockedStreams int                    `json:"credit_blocked_streams"`
}

// HalfCloseView reports the per-connection half-close drain arming and the
// active drain window opened when the peer closed its write direction.
type HalfCloseView struct {
	Armed         bool       `json:"armed"`
	Active        bool       `json:"active"`
	Observed      bool       `json:"observed"`
	PeerClosed    bool       `json:"peer_closed,omitempty"`
	ArmedAt       *time.Time `json:"armed_at,omitempty"`
	ObservedAt    *time.Time `json:"observed_at,omitempty"`
	Deadline      *time.Time `json:"deadline,omitempty"`
	TimeoutMS     int64      `json:"timeout_ms,omitempty"`
	SealedBatches int        `json:"sealed_batches,omitempty"`
	SealedRecords int        `json:"sealed_records,omitempty"`
}

type halfCloseState struct {
	armed         bool
	timeout       time.Duration
	armedAt       time.Time
	active        bool
	observedAt    time.Time
	deadline      time.Time
	sealedBatches int
	sealedRecords int
}

func (h *halfCloseState) view() HalfCloseView {
	view := HalfCloseView{
		Armed:         h.armed,
		Active:        h.active,
		Observed:      h.active,
		PeerClosed:    h.active,
		SealedBatches: h.sealedBatches,
		SealedRecords: h.sealedRecords,
		TimeoutMS:     int64(h.timeout / time.Millisecond),
	}
	if !h.armedAt.IsZero() {
		at := h.armedAt
		view.ArmedAt = &at
	}
	if !h.observedAt.IsZero() {
		at := h.observedAt
		view.ObservedAt = &at
	}
	if !h.deadline.IsZero() {
		at := h.deadline
		view.Deadline = &at
	}
	return view
}

type session struct {
	id          uint64
	server      *Server
	socket      *socket
	receiver    chan input
	inspections chan inspection
	operator    chan sessionAction
	closing     chan struct{}
	done        chan struct{}
	once        sync.Once
	readerDone  chan struct{}
	queue       *aggregate.Accumulator
	deadlines   *schedule.Queue
	ledger      *receipt.Ledger
	lag         schedule.Lag

	policy  policy.Snapshot
	updates <-chan uint64
	label   string
	drainAt time.Time
	hc      halfCloseState
}

func newSession(server *Server, id uint64, socket *socket) *session {
	opts := server.options
	return &session{
		id: id, server: server, socket: socket,
		receiver: make(chan input, opts.Inputs), inspections: make(chan inspection),
		operator: make(chan sessionAction),
		closing:  make(chan struct{}), done: make(chan struct{}), readerDone: make(chan struct{}),
		queue:     aggregate.New(opts.Aggregate),
		deadlines: schedule.NewQueue(opts.Aggregate.Streams + opts.Receipt.InFlight),
		ledger:    receipt.New(opts.Receipt),
	}
}

func (s *session) stop() {
	s.once.Do(func() {
		close(s.closing)
		s.socket.conn.Close()
	})
}

func (s *session) run() {
	current, updates, unsubscribe := s.server.store.Subscribe()
	defer unsubscribe()
	s.policy = current
	s.updates = updates
	defer close(s.done)
	if err := s.socket.conn.SetReadDeadline(time.Now().Add(s.server.options.HandshakeTimeout)); err != nil {
		reason := s.closeReason(sample.HandshakeError)
		s.stop()
		s.server.collector.Close(s.id, s.server.clock.Now(), reason, 0)
		return
	}
	go s.readInput()
	reason := s.handshake()
	if reason == "" {
		reason = s.serve()
	}
	reason = s.closeReason(reason)
	s.stop()
	<-s.readerDone
	now := s.server.clock.Now()
	for _, result := range s.ledger.Disconnect(now) {
		s.server.collector.Final(s.id, result)
	}
	s.server.collector.Close(s.id, now, reason, s.queue.Counts().Records())
}

func (s *session) closeReason(reason sample.CloseReason) sample.CloseReason {
	select {
	case <-s.closing:
		return sample.Shutdown
	default:
		return reason
	}
}

func (s *session) readInput() {
	defer close(s.readerDone)
	lines := newLineReader(s.socket, s.server.options.RequestBytes)
	for {
		line, err := lines.next()
		if err != nil {
			s.deliver(input{err: err, terminal: true})
			return
		}
		command, err := decodeCommand(line)
		if err == nil && command.Payload != nil && len(*command.Payload) > aggregate.MaxPayload {
			err = invalid("payload", "payload exceeds the application record limit")
		}
		if !s.deliver(input{command: command, err: err}) {
			return
		}
	}
}

func (s *session) deliver(message input) bool {
	select {
	case s.receiver <- message:
		return true
	case <-s.closing:
		return false
	}
}

func (s *session) handshake() sample.CloseReason {
	select {
	case <-s.closing:
		return sample.Shutdown
	case received := <-s.receiver:
		if received.err != nil {
			var protocol *CommandError
			if errors.As(received.err, &protocol) {
				s.noteProtocolFailure(protocol)
				_ = s.writeNotice(protocol.Code, protocol.Detail)
			}
			return sample.HandshakeError
		}
		command := received.command
		if command.Op != "hello" {
			_ = s.writeNotice("handshake", "first command must be hello")
			return sample.HandshakeError
		}
		s.label = command.Label
		if err := s.socket.conn.SetReadDeadline(time.Time{}); err != nil {
			return sample.HandshakeError
		}
		s.observePolicy()
		s.server.collector.Label(s.id, s.label, s.server.clock.Now(), s.policy.Generation)
		err := s.writeControl(Message{
			Type: "welcome", Version: ProtocolVersion, PID: s.server.pid, Session: s.id, Generation: s.policy.Generation,
		})
		if err != nil {
			return sample.WriteError
		}
		return ""
	}
}

var readyTick = func() <-chan struct{} {
	channel := make(chan struct{})
	close(channel)
	return channel
}()

func (s *session) serve() sample.CloseReason {
	alarm := schedule.NewAlarm(s.server.clock)
	defer alarm.Stop()
	for {
		more, err := s.pump()
		if err != nil {
			return writeOrInternal(err)
		}
		now := s.server.clock.Now()
		if s.hc.active {
			if !s.hc.deadline.IsZero() && !s.hc.deadline.After(now) {
				return s.finishHalfCloseDrain()
			}
		} else if !s.drainAt.IsZero() && (s.empty() || !s.drainAt.After(now)) {
			return s.finishDrain()
		}
		wake := alarm.Arm(s.nextWake())
		var again <-chan struct{}
		if more {
			again = readyTick
		}
		select {
		case <-s.closing:
			return sample.Shutdown
		case <-wake:
			alarm.Fired()
		case <-again:
		case <-s.updates:
			s.observePolicy()
		case request := <-s.inspections:
			s.inspect(request)
		case action := <-s.operator:
			s.perform(action)
		case received := <-s.receiver:
			reason := s.receive(received)
			if reason != "" {
				return reason
			}
		}
	}
}

func (s *session) observePolicy() {
	current := s.server.store.Current()
	if current.Generation > s.policy.Generation {
		s.policy = current
		s.server.collector.Applied(s.id, current.Generation, s.server.clock.Now())
	}
}

func (s *session) nextWake() time.Time {
	at := s.drainAt
	if s.hc.active && !s.hc.deadline.IsZero() && (at.IsZero() || s.hc.deadline.Before(at)) {
		at = s.hc.deadline
	}
	if event, ok := s.deadlines.Peek(); ok && (at.IsZero() || event.At.Before(at)) {
		at = event.At
	}
	return at
}

func (s *session) empty() bool {
	return s.queue.Counts().Records() == 0 && s.ledger.View(false).Active == 0
}

func (s *session) finishDrain() sample.CloseReason {
	if s.empty() {
		if err := s.writeControl(Message{Type: "bye", Code: "drained", Session: s.id}); err != nil {
			return writeOrInternal(err)
		}
		return sample.NormalClose
	}
	if err := s.writeControl(Message{
		Type: "bye", Code: "drain_timeout", Session: s.id, Queued: s.queue.Counts().Records(),
		InFlight: s.ledger.View(false).Active,
	}); err != nil {
		return writeOrInternal(err)
	}
	return sample.NormalClose
}

func (s *session) inspect(request inspection) {
	select {
	case <-request.canceled:
		return
	default:
	}
	s.observePolicy()
	view := RuntimeView{
		Session: s.id, Label: s.label, Generation: s.policy.Generation,
		Queue: s.queue.Counts(), Deadlines: s.deadlines.View(request.detail),
		SchedulerLag: s.lag.View(), Receipt: s.ledger.View(request.detail),
	}
	if request.detail {
		view.Streams = s.queue.Streams()
		state, err := s.socket.status()
		if err == nil {
			view.Socket = &state
		}
	}
	view.OldestReady, view.CreditBlockedStreams = s.queue.Pressure(s.ledger.CanStart)
	view.OldestOpen = s.queue.OldestOpen()
	if !s.drainAt.IsZero() {
		deadline := s.drainAt
		view.Draining = true
		view.DrainDeadline = &deadline
	}
	view.HalfClose = s.hc.view()
	if s.hc.armed {
		view.HalfCloseArmed = true
	}
	if s.hc.active {
		deadline := s.hc.deadline
		view.HalfCloseActive = true
		view.HalfCloseDeadline = &deadline
		if view.DrainDeadline == nil {
			view.Draining = true
			view.DrainDeadline = &deadline
		}
	}
	request.result <- view
}

func (s *session) receive(received input) sample.CloseReason {
	if received.err != nil {
		return s.receiveError(received)
	}
	s.observePolicy()
	if err := s.command(received.command); err != nil {
		return writeOrInternal(err)
	}
	return ""
}

func (s *session) receiveError(received input) sample.CloseReason {
	var protocol *CommandError
	if errors.As(received.err, &protocol) {
		s.noteProtocolFailure(protocol)
		if err := s.writeNotice(protocol.Code, protocol.Detail); err != nil {
			return writeOrInternal(err)
		}
		if protocol.Fatal || received.terminal {
			return sample.ProtocolError
		}
		return ""
	}
	// A clean EOF is the peer closing its write direction (TCP FIN). For a
	// session explicitly armed for maintenance half-close draining, keep the
	// read side gone but the write side open and flush the accepted tail.
	if errors.Is(received.err, io.EOF) && s.hc.armed && !s.hc.active {
		return s.beginHalfCloseDrain(s.server.clock.Now())
	}
	return sample.PeerLost
}

// beginHalfCloseDrain opens the bounded half-close drain window: every open
// batch is sealed immediately so all accepted-but-unsent records become
// eligible for ordered delivery to the peer, which is still reading.
func (s *session) beginHalfCloseDrain(now time.Time) sample.CloseReason {
	s.hc.active = true
	s.hc.observedAt = now
	timeout := s.hc.timeout
	if timeout <= 0 {
		timeout = s.server.options.HalfCloseDrainTimeout
	}
	if timeout <= 0 {
		timeout = s.server.options.DrainTimeout
	}
	s.hc.deadline = now.Add(timeout)
	for _, change := range s.queue.FlushAll(now, aggregate.CauseHalfClose) {
		if err := s.applyChange(change); err != nil {
			return writeOrInternal(err)
		}
		s.hc.sealedBatches += change.SealedBatches
		s.hc.sealedRecords += change.SealedRecords
	}
	s.server.collector.Journal.Append(sample.Event{
		At: now, Kind: "half_close_drain", Session: s.id,
		Records: s.hc.sealedRecords, Reason: "peer_write_closed",
		Generation: s.policy.Generation,
	})
	return ""
}

// finishHalfCloseDrain closes the drain window at its deadline. Records still
// queued mean the deadline was reached before delivery completed; batches that
// were fully sent but never acknowledged remain active in the receipt ledger
// until the session is torn down and are therefore still reported pending.
func (s *session) finishHalfCloseDrain() sample.CloseReason {
	queued := s.queue.Counts().Records()
	inFlight := s.ledger.View(false).Active
	code := "drained"
	if queued > 0 {
		code = "drain_timeout"
	}
	if err := s.writeControl(Message{
		Type: "bye", Code: code, Mode: "half_close", Session: s.id,
		Queued: queued, InFlight: inFlight,
	}); err != nil {
		return writeOrInternal(err)
	}
	s.server.collector.Journal.Append(sample.Event{
		At: s.server.clock.Now(), Kind: "half_close_drain", Session: s.id,
		Records: queued, Reason: code, Generation: s.policy.Generation,
	})
	return sample.NormalClose
}

func writeOrInternal(err error) sample.CloseReason {
	var writeError *socketWriteError
	if errors.As(err, &writeError) {
		return sample.WriteError
	}
	return sample.InternalError
}
