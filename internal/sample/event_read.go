package sample

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"flushmeter/internal/policy"
)

var ErrFutureCursor = errors.New("cursor is ahead of the event journal")

func (j *Journal) readOrWatch(query EventsQuery) (EventPage, <-chan struct{}, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if query.After > j.sequence {
		return EventPage{}, nil, ErrFutureCursor
	}
	page := j.readLocked(query)
	if len(page.Events) > 0 || page.Gap {
		return page, nil, nil
	}
	if j.changed == nil {
		j.changed = make(chan struct{})
	}
	return page, j.changed, nil
}

// Follow waits for matching events without polling the journal or holding its
// lock across a wait. The cursor advances across nonmatching events.
func (j *Journal) Follow(ctx context.Context, query EventsQuery) (EventPage, error) {
	for {
		page, signal, err := j.readOrWatch(query)
		if err != nil || signal == nil {
			return page, err
		}
		query.After = page.Next
		select {
		case <-signal:
		case <-ctx.Done():
			return j.Read(query), nil
		}
	}
}

func (j *Journal) BatchTimeline(session, batch uint64) (BatchTimeline, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	report := BatchTimeline{Session: session, Batch: batch, Latest: j.sequence, Events: make([]Event, 0, 4)}
	if j.sequence == 0 {
		return report, false
	}
	capacity := uint64(len(j.entries))
	report.Earliest = j.sequence - min(capacity, j.sequence) + 1
	for id := report.Earliest; id <= report.Latest; id++ {
		event := j.entries[(id-1)%capacity]
		if event.Session != session || event.Batch != batch {
			continue
		}
		if event.Kind == "sent" && event.Attempt == 1 {
			report.FirstSendRetained = true
		}
		if event.Kind == "receipt" {
			report.TerminalRetained = true
		}
		if len(report.Events) == 0 {
			report.Stream = event.Stream
			report.Generation = event.Generation
			report.First = event.First
			report.Last = event.Last
		}
		report.Events = append(report.Events, event)
	}
	return report, len(report.Events) > 0
}

func (c *Collector) registerHTTP(mux *http.ServeMux) {
	mux.HandleFunc("/events/follow", c.Journal.followHTTP)
	mux.HandleFunc("/events/batch", c.batchHTTP)
	mux.HandleFunc("/events/batches", c.batchesHTTP)
}

func (j *Journal) followHTTP(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	values := r.URL.Query()
	after, goodAfter := parseID(values, "after")
	session, goodSession := parseID(values, "session")
	limit, goodLimit := parseID(values, "limit")
	wait, goodWait := parseID(values, "wait_ms")
	kind := values.Get("kind")
	if !goodAfter || !goodSession || !goodLimit || !goodWait || wait > 4000 || limit > 512 || len(kind) > 32 {
		badQuery(w, "invalid cursor, event filter, limit or wait_ms")
		return
	}
	if limit == 0 {
		limit = 64
	}
	if wait == 0 {
		wait = 1000
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(wait)*time.Millisecond)
	defer cancel()
	page, err := j.Follow(ctx, EventsQuery{After: after, Session: session, Kind: kind, Limit: int(limit)})
	if errors.Is(err, ErrFutureCursor) {
		policy.WriteJSON(w, http.StatusConflict, policy.HTTPError{Code: "future_cursor", Detail: err.Error()})
		return
	}
	policy.WriteJSON(w, http.StatusOK, page)
}

func (c *Collector) batchHTTP(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	values := r.URL.Query()
	session, sessionErr := strconv.ParseUint(values.Get("session"), 10, 64)
	batch, batchErr := strconv.ParseUint(values.Get("batch"), 10, 64)
	if sessionErr != nil || batchErr != nil || session == 0 || batch == 0 {
		badQuery(w, "positive session and batch IDs are required")
		return
	}
	report, retained := c.BatchTimeline(session, batch)
	status := http.StatusOK
	if !retained {
		status = http.StatusNotFound
	}
	policy.WriteJSON(w, status, report)
}

type BatchListPage struct {
	Session uint64          `json:"session,omitempty"`
	Count   int             `json:"count"`
	Batches []BatchEvidence `json:"batches"`
}

func (c *Collector) batchesHTTP(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	values := r.URL.Query()
	session, goodSession := parseID(values, "session")
	limit, goodLimit := parseID(values, "limit")
	if !goodSession || !goodLimit || limit > batchHistory {
		badQuery(w, "session must be unsigned and limit must be at most the retained batch count")
		return
	}
	if limit == 0 {
		limit = 32
	}
	batches := c.recentBatches(session, int(limit))
	policy.WriteJSON(w, http.StatusOK, BatchListPage{Session: session, Count: len(batches), Batches: batches})
}
