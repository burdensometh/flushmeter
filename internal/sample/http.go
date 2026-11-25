package sample

import (
	"net/http"
	"net/url"
	"strconv"
	"time"

	"flushmeter/internal/policy"
)

func RegisterHTTP(mux *http.ServeMux, c *Collector, now func() time.Time) {
	c.Journal.registerHTTP(mux)
	registerProcess(mux, c.started, now)
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		query := r.URL.Query()
		session, ok := parseID(query, "session")
		stream := query.Get("stream")
		if !ok || (stream != "" && (session == 0 || !policy.ValidName(stream))) {
			badQuery(w, "session and stream must identify a tracked stream")
			return
		}
		report, found := c.Report(now(), session, stream, query.Get("histogram") == "1")
		if !found {
			policy.WriteJSON(w, http.StatusNotFound, policy.HTTPError{Code: "missing_sample", Detail: "session or stream sample not found"})
			return
		}
		policy.WriteJSON(w, http.StatusOK, report)
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		query := r.URL.Query()
		after, validAfter := parseID(query, "after")
		session, validSession := parseID(query, "session")
		limit, validLimit := parseID(query, "limit")
		if !validAfter || !validSession || !validLimit || limit > 512 || len(query.Get("kind")) > 32 {
			badQuery(w, "after and session must be unsigned, and limit must be at most 512")
			return
		}
		if limit == 0 {
			limit = 64
		}
		page := c.Journal.Read(EventsQuery{After: after, Session: session, Kind: query.Get("kind"), Limit: int(limit)})
		policy.WriteJSON(w, http.StatusOK, page)
	})
	mux.HandleFunc("/sessions", func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		policy.WriteJSON(w, http.StatusOK, c.Sessions(r.URL.Query().Get("active") == "1"))
	})
}

func getOnly(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet {
		policy.MethodError(w, "GET")
		return false
	}
	return true
}

func parseID(query url.Values, key string) (uint64, bool) {
	raw := query.Get(key)
	if raw == "" {
		return 0, true
	}
	id, err := strconv.ParseUint(raw, 10, 64)
	return id, err == nil
}

func badQuery(w http.ResponseWriter, detail string) {
	policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{Code: "invalid_query", Detail: detail})
}
