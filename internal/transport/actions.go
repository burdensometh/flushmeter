package transport

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/sample"
)

type ActionView struct {
	Session         uint64           `json:"session"`
	Operation       string           `json:"operation"`
	Stream          string           `json:"stream,omitempty"`
	Generation      uint64           `json:"generation"`
	AlreadyDraining bool             `json:"already_draining,omitempty"`
	DrainDeadline   *time.Time       `json:"drain_deadline,omitempty"`
	StreamPaused    bool             `json:"stream_paused,omitempty"`
	StateChanged    bool             `json:"state_changed,omitempty"`
	SealedBatches   int              `json:"sealed_batches"`
	SealedRecords   int              `json:"sealed_records"`
	Queue           aggregate.Counts `json:"queue"`
}

type actionReply struct {
	view ActionView
	err  error
}

type sessionAction struct {
	operation string
	stream    string
	canceled  <-chan struct{}
	result    chan actionReply
}

func (s *session) perform(action sessionAction) {
	select {
	case <-action.canceled:
		return
	default:
	}
	s.observePolicy()
	now := s.server.clock.Now()
	out := ActionView{
		Session: s.id, Operation: action.operation, Stream: action.stream, Generation: s.policy.Generation,
	}
	var changes []aggregate.Mutation
	switch action.operation {
	case "flush":
		if action.stream == "" {
			changes = s.queue.FlushAll(now, aggregate.CauseManual)
		} else {
			changes = []aggregate.Mutation{s.queue.Flush(now, action.stream, aggregate.CauseManual)}
		}
	case "pause":
		if len(s.paused) >= s.server.options.Aggregate.Streams && !s.isPaused(action.stream) {
			action.result <- actionReply{err: ErrStreamLimit}
			return
		}
		out.StateChanged = s.pauseStream(action.stream)
		out.StreamPaused = true
	case "resume":
		changed, resumeErr := s.resumeStream(action.stream, now)
		if resumeErr != nil {
			action.result <- actionReply{err: resumeErr}
			return
		}
		out.StateChanged = changed
		out.StreamPaused = s.isPaused(action.stream)
		if changed {
			s.notifyKick()
		}
	case "drain":
		out.AlreadyDraining = !s.drainAt.IsZero()
		if !out.AlreadyDraining {
			s.drainAt = now.Add(s.server.options.DrainTimeout)
			changes = s.queue.FlushAll(now, aggregate.CauseDrain)
		}
		deadline := s.drainAt
		out.DrainDeadline = &deadline
	}
	for _, change := range changes {
		if err := s.applyChange(change); err != nil {
			action.result <- actionReply{err: err}
			return
		}
		out.SealedBatches += change.SealedBatches
		out.SealedRecords += change.SealedRecords
	}
	out.Queue = s.queue.Counts()
	s.server.collector.Journal.Append(sample.Event{
		At: now, Kind: "operator_action", Session: s.id, Stream: action.stream,
		Records: out.SealedRecords, Reason: action.operation, Generation: s.policy.Generation,
	})
	action.result <- actionReply{view: out}
}

func (s *Server) action(ctx context.Context, id uint64, op, stream string) (ActionView, error) {
	s.mu.Lock()
	state := s.connections[id]
	s.mu.Unlock()
	if state == nil {
		return ActionView{}, ErrSessionMissing
	}
	request := sessionAction{operation: op, stream: stream, canceled: ctx.Done(), result: make(chan actionReply, 1)}
	select {
	case <-ctx.Done():
		return ActionView{}, ErrSessionBusy
	case <-state.done:
		return ActionView{}, ErrSessionMissing
	case state.operator <- request:
	}
	select {
	case <-ctx.Done():
		return ActionView{}, ErrSessionBusy
	case result := <-request.result:
		return result.view, result.err
	case <-state.done:
		select {
		case result := <-request.result:
			return result.view, result.err
		default:
			return ActionView{}, ErrSessionMissing
		}
	}
}

func (s *Server) actionHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		policy.MethodError(w, "POST")
		return
	}
	id, parseErr := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if parseErr != nil || id == 0 {
		policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{Code: "id", Detail: "session id must be positive"})
		return
	}
	operation := r.PathValue("op")
	stream := r.URL.Query().Get("stream")
	switch operation {
	case "flush":
		if stream != "" && !policy.ValidName(stream) {
			policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{
				Code: "action", Detail: "flush target must be a valid stream name",
			})
			return
		}
	case "drain":
		if stream != "" {
			policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{
				Code: "action", Detail: "drain does not take a stream target",
			})
			return
		}
	case "pause", "resume":
		if !policy.ValidName(stream) {
			policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{
				Code: "action", Detail: operation + " requires a valid stream",
			})
			return
		}
	default:
		policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{
			Code: "action", Detail: "expected flush, drain, pause or resume",
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
	defer cancel()
	view, err := s.action(ctx, id, operation, stream)
	switch {
	case err == nil:
		policy.WriteJSON(w, http.StatusOK, view)
	case errors.Is(err, ErrSessionMissing):
		policy.WriteJSON(w, http.StatusNotFound, policy.HTTPError{Code: "session", Detail: err.Error()})
	case errors.Is(err, ErrSessionBusy):
		policy.WriteJSON(w, http.StatusServiceUnavailable, policy.HTTPError{Code: "busy", Detail: err.Error()})
	case errors.Is(err, ErrStreamLimit):
		policy.WriteJSON(w, http.StatusConflict, policy.HTTPError{Code: "stream_limit", Detail: err.Error()})
	default:
		policy.WriteJSON(w, http.StatusInternalServerError, policy.HTTPError{Code: "action", Detail: err.Error()})
	}
}
