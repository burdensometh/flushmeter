package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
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
	Armed           bool             `json:"armed,omitempty"`
	AlreadyDraining bool             `json:"already_draining,omitempty"`
	AlreadyArmed    bool             `json:"already_armed,omitempty"`
	DrainDeadline   *time.Time       `json:"drain_deadline,omitempty"`
	HalfClose       *HalfCloseView   `json:"half_close_drain,omitempty"`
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
	deadline  time.Duration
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
	case "drain":
		if s.hc.active {
			out.AlreadyDraining = true
			deadline := s.hc.deadline
			out.DrainDeadline = &deadline
		} else {
			out.AlreadyDraining = !s.drainAt.IsZero()
			if !out.AlreadyDraining {
				s.drainAt = now.Add(s.server.options.DrainTimeout)
				changes = s.queue.FlushAll(now, aggregate.CauseDrain)
			}
			deadline := s.drainAt
			out.DrainDeadline = &deadline
		}
	case "half_close_drain":
		out.Armed = true
		out.AlreadyArmed = s.hc.armed
		if !s.hc.armed {
			s.hc.armed = true
			s.hc.armedAt = now
			timeout := action.deadline
			if timeout <= 0 {
				timeout = s.server.options.HalfCloseDrainTimeout
			}
			if timeout <= 0 {
				timeout = s.server.options.DrainTimeout
			}
			s.hc.timeout = timeout
		}
		hc := s.hc.view()
		out.HalfClose = &hc
		if s.hc.active {
			deadline := s.hc.deadline
			out.DrainDeadline = &deadline
			out.AlreadyDraining = true
		}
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

func (s *Server) action(ctx context.Context, id uint64, op, stream string, deadline time.Duration) (ActionView, error) {
	s.mu.Lock()
	state := s.connections[id]
	s.mu.Unlock()
	if state == nil {
		return ActionView{}, ErrSessionMissing
	}
	request := sessionAction{
		operation: op, stream: stream, deadline: deadline,
		canceled: ctx.Done(), result: make(chan actionReply, 1),
	}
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

// halfCloseRequest is the optional JSON body accepted by the half-close
// drain arming action. Every field is optional; the transport default applies.
type halfCloseRequest struct {
	DeadlineMS       *int64 `json:"deadline_ms"`
	HalfCloseDrainMS *int64 `json:"half_close_drain_ms"`
	DrainMS          *int64 `json:"drain_ms"`
	DrainTimeoutMS   *int64 `json:"drain_timeout_ms"`
	TimeoutMS        *int64 `json:"timeout_ms"`
	Deadline         string `json:"deadline"`
	HalfClose        *bool  `json:"half_close"`
	HalfCloseAlias   *bool  `json:"halfclose"`
	Enabled          *bool  `json:"enabled"`
	Mode             string `json:"mode"`
}

// normalizeActionOp maps the path operation (including the natural
// half-close-drain spellings) to the internal action name.
func normalizeActionOp(raw string) (string, bool) {
	switch raw {
	case "flush":
		return "flush", true
	case "drain":
		return "drain", true
	case "half_close_drain", "half-close-drain",
		"halfclose_drain", "halfclose-drain",
		"half_close", "half-close", "halfclose",
		"half_close_draining", "half-close-draining",
		"hc_drain", "hc-drain", "hcdrain", "hc":
		return "half_close_drain", true
	default:
		return "", false
	}
}

func truthyQuery(r *http.Request, keys ...string) bool {
	query := r.URL.Query()
	for _, key := range keys {
		values, present := query[key]
		if !present {
			continue
		}
		if len(values) == 0 || values[0] == "" {
			return true
		}
		switch strings.ToLower(values[0]) {
		case "1", "true", "yes", "on", "enable", "enabled":
			return true
		}
	}
	return false
}

func (req halfCloseRequest) halfCloseRequestedByBody() bool {
	if req.HalfClose != nil && *req.HalfClose {
		return true
	}
	if req.HalfCloseAlias != nil && *req.HalfCloseAlias {
		return true
	}
	if req.Enabled != nil && *req.Enabled && isHalfCloseMode(req.Mode) {
		return true
	}
	return isHalfCloseMode(req.Mode)
}

func isHalfCloseMode(mode string) bool {
	switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(mode), "_", "-")) {
	case "half-close", "halfclose", "hc", "half-close-drain", "halfclose-drain":
		return true
	default:
		return false
	}
}

// parseHalfCloseDeadline resolves an optional per-connection drain window from
// query parameters or the JSON body. Zero means the server default.
func parseHalfCloseDeadline(r *http.Request, body halfCloseRequest) (time.Duration, error) {
	var milliseconds int64
	found := false
	for _, key := range []string{
		"deadline_ms", "half_close_drain_ms", "hc_drain_ms", "drain_timeout_ms",
		"drain_ms", "timeout_ms",
	} {
		raw := r.URL.Query().Get(key)
		if raw == "" {
			continue
		}
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("query parameter %s must be integer milliseconds", key)
		}
		milliseconds, found = value, true
		break
	}
	if raw := r.URL.Query().Get("deadline"); raw != "" {
		if d, err := parseDeadlineValue(raw); err == nil {
			return clampHalfCloseDeadline(d)
		}
		if value, err := strconv.ParseInt(raw, 10, 64); err == nil {
			milliseconds, found = value, true
		}
	}
	for _, candidate := range []*int64{
		body.DeadlineMS, body.HalfCloseDrainMS, body.DrainTimeoutMS, body.DrainMS, body.TimeoutMS,
	} {
		if candidate != nil {
			milliseconds, found = *candidate, true
			break
		}
	}
	if body.Deadline != "" {
		if d, err := parseDeadlineValue(body.Deadline); err == nil {
			return clampHalfCloseDeadline(d)
		}
		if value, err := strconv.ParseInt(body.Deadline, 10, 64); err == nil {
			milliseconds, found = value, true
		}
	}
	if !found {
		return 0, nil
	}
	return clampHalfCloseDeadline(time.Duration(milliseconds) * time.Millisecond)
}

func parseDeadlineValue(raw string) (time.Duration, error) {
	return time.ParseDuration(strings.TrimSpace(raw))
}

func clampHalfCloseDeadline(d time.Duration) (time.Duration, error) {
	if d < 10*time.Millisecond || d > time.Minute {
		return 0, errors.New("deadline must be within 10ms–1m")
	}
	return d, nil
}

func decodeHalfCloseBody(r *http.Request) halfCloseRequest {
	var request halfCloseRequest
	if r.Body == nil {
		return request
	}
	contentType := r.Header.Get("Content-Type")
	if !strings.Contains(strings.ToLower(contentType), "json") {
		return request
	}
	decoder := json.NewDecoder(io.LimitReader(r.Body, 4096))
	if err := decoder.Decode(&request); err != nil && !errors.Is(err, io.EOF) {
		// A malformed body must not mask a valid path action; the deadline
		// simply falls back to the default when no usable fields are present.
		return halfCloseRequest{}
	}
	return request
}

func (s *Server) actionHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		policy.MethodError(w, "POST, PUT")
		return
	}
	id, parseErr := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if parseErr != nil || id == 0 {
		policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{Code: "id", Detail: "session id must be positive"})
		return
	}
	rawOperation := r.PathValue("op")
	operation, known := normalizeActionOp(rawOperation)
	body := decodeHalfCloseBody(r)
	if rawOperation == "drain" && (truthyQuery(r, "half_close", "halfclose", "hc") ||
		isHalfCloseMode(r.URL.Query().Get("mode")) || body.halfCloseRequestedByBody()) {
		operation = "half_close_drain"
		known = true
	}
	if !known {
		policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{
			Code:   "action",
			Detail: "expected flush, drain, or half-close-drain (and its half_close/halfclose/hc aliases)",
		})
		return
	}
	stream := ""
	if operation == "flush" {
		stream = r.URL.Query().Get("stream")
		if stream != "" && !policy.ValidName(stream) {
			policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{Code: "stream", Detail: "invalid stream name"})
			return
		}
	}
	deadline, err := parseHalfCloseDeadline(r, body)
	if err != nil {
		policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{Code: "deadline", Detail: err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
	defer cancel()
	view, err := s.action(ctx, id, operation, stream, deadline)
	switch {
	case err == nil:
		policy.WriteJSON(w, http.StatusOK, view)
	case errors.Is(err, ErrSessionMissing):
		policy.WriteJSON(w, http.StatusNotFound, policy.HTTPError{Code: "session", Detail: err.Error()})
	case errors.Is(err, ErrSessionBusy):
		policy.WriteJSON(w, http.StatusServiceUnavailable, policy.HTTPError{Code: "busy", Detail: err.Error()})
	default:
		policy.WriteJSON(w, http.StatusInternalServerError, policy.HTTPError{Code: "action", Detail: err.Error()})
	}
}
