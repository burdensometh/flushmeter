package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"flushmeter/internal/policy"
	"flushmeter/internal/sample"
	"flushmeter/internal/schedule"
)

type Server struct {
	listener    *net.TCPListener
	options     Options
	store       *policy.Store
	collector   *sample.Collector
	clock       schedule.Clock
	pid         int
	mu          sync.Mutex
	connections map[uint64]*session
	nextID      uint64
	stopping    bool
	active      sync.WaitGroup
}

func NewServer(listener *net.TCPListener, opts Options, store *policy.Store, collector *sample.Collector, clock schedule.Clock, pid int) (*Server, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	return &Server{
		listener: listener, options: opts, store: store, collector: collector, clock: clock,
		pid: pid, connections: make(map[uint64]*session),
	}, nil
}

func (s *Server) Serve() error {
	for {
		conn, err := s.listener.AcceptTCP()
		if err != nil {
			if errors.Is(err, net.ErrClosed) && s.Stopping() {
				return nil
			}
			return fmt.Errorf("accept: %w", err)
		}
		if s.options.SocketSendBuffer > 0 {
			if err := conn.SetWriteBuffer(s.options.SocketSendBuffer); err != nil {
				conn.Close()
				s.collector.RefusedConnection(s.clock.Now())
				continue
			}
		}
		s.admit(conn)
	}
}

func (s *Server) admit(conn *net.TCPConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || len(s.connections) >= s.options.MaxConnections {
		s.collector.RefusedConnection(s.clock.Now())
		conn.Close()
		return
	}
	s.nextID++
	id := s.nextID
	socket, err := newSocket(conn, s.options.WriteTimeout, s.options.WriteChunk, func(call sample.IOCall) {
		s.collector.IO(id, call)
	})
	if err != nil {
		s.collector.RefusedConnection(s.clock.Now())
		conn.Close()
		return
	}
	state := newSession(s, id, socket)
	s.connections[id] = state
	s.collector.Open(id, conn.RemoteAddr().String(), s.clock.Now())
	s.active.Add(1)
	go s.run(state)
}

func (s *Server) run(state *session) {
	defer s.active.Done()
	state.run()
	s.mu.Lock()
	delete(s.connections, state.id)
	s.mu.Unlock()
}

func (s *Server) Stopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopping
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if !s.stopping {
		s.stopping = true
		s.listener.Close()
		for _, state := range s.connections {
			state.stop()
		}
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		s.active.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

var (
	ErrSessionMissing = errors.New("active session not found")
	ErrSessionBusy    = errors.New("session is busy")
)

func (s *Server) Inspect(ctx context.Context, id uint64, detail bool) (RuntimeView, error) {
	s.mu.Lock()
	state := s.connections[id]
	s.mu.Unlock()
	if state == nil {
		return RuntimeView{}, ErrSessionMissing
	}
	request := inspection{
		detail: detail, result: make(chan RuntimeView, 1),
		failed: make(chan error, 1), canceled: ctx.Done(),
	}
	select {
	case <-ctx.Done():
		return RuntimeView{}, ErrSessionBusy
	case <-state.done:
		return RuntimeView{}, ErrSessionMissing
	case state.inspections <- request:
	}
	select {
	case <-ctx.Done():
		return RuntimeView{}, ErrSessionBusy
	case <-state.done:
		return RuntimeView{}, ErrSessionMissing
	case err := <-request.failed:
		return RuntimeView{}, err
	case view := <-request.result:
		return view, nil
	}
}
