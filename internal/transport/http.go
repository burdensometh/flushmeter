package transport

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"flushmeter/internal/policy"
)

func (s *Server) RegisterHTTP(mux *http.ServeMux) {
	mux.HandleFunc("/runtime/session", s.inspectHTTP)
	mux.HandleFunc("/runtime/limits", s.limitsHTTP)
	mux.HandleFunc("/runtime/sessions/{id}/{op}", s.actionHTTP)
	mux.HandleFunc("/health", s.healthHTTP)
	s.registerBacklogRoutes(mux)
}

func (s *Server) healthHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		policy.MethodError(w, "GET")
		return
	}
	type health struct {
		Ready    bool   `json:"ready"`
		PID      int    `json:"pid"`
		Data     string `json:"data"`
		Protocol int    `json:"protocol"`
	}
	ready := !s.Stopping()
	status := http.StatusOK
	if !ready {
		status = http.StatusServiceUnavailable
	}
	policy.WriteJSON(w, status, health{ready, s.pid, s.listener.Addr().String(), ProtocolVersion})
}

func (s *Server) inspectHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		policy.MethodError(w, "GET")
		return
	}
	id, err := strconv.ParseUint(r.URL.Query().Get("id"), 10, 64)
	if err != nil || id == 0 {
		policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{Code: "id", Detail: "a positive session id is required"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
	defer cancel()
	view, err := s.Inspect(ctx, id, r.URL.Query().Get("detail") == "1")
	switch {
	case err == nil:
		policy.WriteJSON(w, http.StatusOK, view)
	case errors.Is(err, ErrSessionMissing):
		policy.WriteJSON(w, http.StatusNotFound, policy.HTTPError{Code: "session", Detail: err.Error()})
	default:
		policy.WriteJSON(w, http.StatusServiceUnavailable, policy.HTTPError{Code: "busy", Detail: err.Error()})
	}
}
