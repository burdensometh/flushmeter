package transport

import (
	"errors"
	"sort"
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
	Queue                aggregate.Counts       `json:"queue"`
	Streams              []aggregate.StreamView `json:"streams,omitempty"`
	Deadlines            schedule.QueueView     `json:"deadlines"`
	SchedulerLag         schedule.LagView       `json:"scheduler_lag"`
	Receipt              receipt.View           `json:"receipt"`
	Socket               *SocketView            `json:"socket,omitempty"`
	OldestReady          *aggregate.ReadyView   `json:"oldest_ready,omitempty"`
	OldestOpen           *aggregate.OpenHead    `json:"oldest_open,omitempty"`
	CreditBlockedStreams int                    `json:"credit_blocked_streams"`
	PausedStreams        []string               `json:"paused_streams,omitempty"`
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

	// paused holds streams whose outbound output is suspended. heldRetries
	// tracks in-flight batches whose retry deadline fired while paused; they
	// are re-armed when the stream resumes. Both are touched only by the
	// session goroutine.
	paused      map[string]struct{}
	heldRetries map[uint64]struct{}
	// kick wakes the serve loop when a control action changes delivery
	// eligibility without scheduling a new deadline.
	kick chan struct{}
}

func newSession(server *Server, id uint64, socket *socket) *session {
	opts := server.options
	return &session{
		id: id, server: server, socket: socket,
		receiver: make(chan input, opts.Inputs), inspections: make(chan inspection),
		operator: make(chan sessionAction),
		closing:  make(chan struct{}), done: make(chan struct{}), readerDone: make(chan struct{}),
		queue:       aggregate.New(opts.Aggregate),
		deadlines:   schedule.NewQueue(opts.Aggregate.Streams + opts.Receipt.InFlight),
		ledger:      receipt.New(opts.Receipt),
		paused:      make(map[string]struct{}),
		heldRetries: make(map[uint64]struct{}),
		kick:        make(chan struct{}, 1),
	}
}

// notifyKick asks the serve loop to run another pump pass. It is non-blocking:
// a pending kick already guarantees a fresh pass.
func (s *session) notifyKick() {
	select {
	case s.kick <- struct{}{}:
	default:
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
		if !s.drainAt.IsZero() && (s.empty() || !s.drainAt.After(now)) {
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
		case <-s.kick:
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
	view.OldestReady, view.CreditBlockedStreams = s.queue.Pressure(s.canStart)
	view.OldestOpen = s.queue.OldestOpen()
	if len(s.paused) > 0 {
		view.PausedStreams = make([]string, 0, len(s.paused))
		for name := range s.paused {
			view.PausedStreams = append(view.PausedStreams, name)
		}
		sort.Strings(view.PausedStreams)
	}
	if !s.drainAt.IsZero() {
		deadline := s.drainAt
		view.Draining = true
		view.DrainDeadline = &deadline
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
	return sample.PeerLost
}

func writeOrInternal(err error) sample.CloseReason {
	var writeError *socketWriteError
	if errors.As(err, &writeError) {
		return sample.WriteError
	}
	return sample.InternalError
}
