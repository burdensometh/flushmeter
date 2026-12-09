package transport

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
)

// Pipeline stages measured by a backlog report. The stages are mutually
// exclusive: every accepted record that has not reached a terminal receipt
// state belongs to exactly one of them.
const (
	StageAggregating     = "aggregating"      // records inside an unsealed batch
	StageAwaitingSend    = "awaiting_send"    // sealed frames waiting for send credit
	StageAwaitingReceipt = "awaiting_receipt" // complete frames waiting for an ack/nack
)

// BacklogStage is one consistent point-in-time measurement of a single stage.
// Wait fields describe how long the stage's oldest occupant has been in this
// stage; age fields describe the oldest record's age since first acceptance,
// i.e. the end-to-end wait of the oldest undelivered record.
type BacklogStage struct {
	Stage          string     `json:"stage"`
	Records        int        `json:"records"`
	Batches        int        `json:"batches"`
	Bytes          int        `json:"bytes"`
	OldestAt       *time.Time `json:"oldest_at,omitempty"`
	OldestRecordAt *time.Time `json:"oldest_record_at,omitempty"`
	OldestWaitMS   int64      `json:"oldest_wait_ms"`
	OldestWaitUS   int64      `json:"oldest_wait_us"`
	OldestAgeMS    int64      `json:"oldest_age_ms"`
	OldestAgeUS    int64      `json:"oldest_age_us"`
	OldestStream   string     `json:"oldest_stream,omitempty"`
	OldestBatch    uint64     `json:"oldest_batch,omitempty"`
	OldestSeq      uint64     `json:"oldest_seq,omitempty"`
	// BlockedStreams is populated for the awaiting_send stage: the number of
	// distinct streams whose ready head cannot currently start.
	BlockedStreams int  `json:"blocked_streams,omitempty"`
	OldestSendable bool `json:"oldest_sendable,omitempty"`
}

// BacklogTotals sums the three stages.
type BacklogTotals struct {
	Records int `json:"records"`
	Batches int `json:"batches"`
	Bytes   int `json:"bytes"`
}

// StreamBacklog is the optional per-stream breakdown of a session report.
type StreamBacklog struct {
	Session                uint64 `json:"session,omitempty"`
	Stream                 string `json:"stream"`
	AggregatingRecords     int    `json:"aggregating_records"`
	AggregatingBatches     int    `json:"aggregating_batches"`
	AwaitingSendRecords    int    `json:"awaiting_send_records"`
	AwaitingSendBatches    int    `json:"awaiting_send_batches"`
	AwaitingReceiptRecords int    `json:"awaiting_receipt_records"`
	AwaitingReceiptBatch   uint64 `json:"awaiting_receipt_batch,omitempty"`
}

// BacklogStages groups the three stage measurements under "stages".
type BacklogStages struct {
	Aggregating     BacklogStage `json:"aggregating"`
	AwaitingSend    BacklogStage `json:"awaiting_send"`
	AwaitingReceipt BacklogStage `json:"awaiting_receipt"`
}

// BacklogReport is the runtime report requested by the operator. A session
// report carries Scope "session"; the process-wide report carries Scope
// "global" and one entry per active session in Sessions.
//
// The three stages are available both under Stages and as flat top-level
// fields, and the Open/Ready/InFlight pointers alias the same values using the
// vocabulary established by the queue and receipt views.
type BacklogReport struct {
	At         time.Time       `json:"at"`
	Scope      string          `json:"scope"`
	Session    uint64          `json:"session,omitempty"`
	Label      string          `json:"label,omitempty"`
	Generation uint64          `json:"generation,omitempty"`
	Stages     BacklogStages   `json:"stages"`
	Totals     BacklogTotals   `json:"totals"`
	Streams    []StreamBacklog `json:"streams,omitempty"`
	Sessions   []BacklogReport `json:"sessions,omitempty"`

	Aggregating     BacklogStage `json:"aggregating"`
	AwaitingSend    BacklogStage `json:"awaiting_send"`
	AwaitingReceipt BacklogStage `json:"awaiting_receipt"`

	Open           *BacklogStage `json:"open,omitempty"`
	Ready          *BacklogStage `json:"ready,omitempty"`
	Sealed         *BacklogStage `json:"sealed,omitempty"`
	InFlight       *BacklogStage `json:"in_flight,omitempty"`
	PendingAck     *BacklogStage `json:"pending_ack,omitempty"`
	PendingReceipt *BacklogStage `json:"pending_receipt,omitempty"`
}

func stageAge(now, since time.Time) time.Duration {
	d := now.Sub(since)
	if d < 0 {
		return 0
	}
	return d
}

func fillWait(stage *BacklogStage, now time.Time, entered, accepted time.Time) {
	wait := stageAge(now, entered)
	age := stageAge(now, accepted)
	stage.OldestWaitMS = wait.Milliseconds()
	stage.OldestWaitUS = wait.Microseconds()
	stage.OldestAgeMS = age.Milliseconds()
	stage.OldestAgeUS = age.Microseconds()
	enteredCopy := entered
	acceptedCopy := accepted
	stage.OldestAt = &enteredCopy
	stage.OldestRecordAt = &acceptedCopy
}

// buildBacklog takes the pressure scan itself; callers that already need the
// pressure view (the runtime inspection) should call assembleBacklog directly.
func (s *session) buildBacklog(now time.Time, detail bool) BacklogReport {
	pressure, blockedStreams := s.queue.Pressure(s.ledger.CanStart)
	return s.assembleBacklog(now, detail, pressure, blockedStreams)
}

// assembleBacklog builds the three-stage snapshot on the session goroutine at
// the single instant now. The Pressure scan is shared with the RuntimeView
// pressure fields so the report and the existing queue view observe the same
// ready queue traversal.
func (s *session) assembleBacklog(now time.Time, detail bool, pressure *aggregate.ReadyView, blockedStreams int) BacklogReport {
	counts := s.queue.Counts()
	openHead := s.queue.OldestOpen()
	receiptRecords, receiptBatches, receiptBytes, receiptOldest := s.ledger.ActiveStage()

	aggregating := BacklogStage{
		Stage:   StageAggregating,
		Records: counts.OpenRecords,
		Batches: counts.OpenBatches,
		Bytes:   counts.OpenBytes,
	}
	if openHead != nil {
		fillWait(&aggregating, now, openHead.Accepted, openHead.Accepted)
		aggregating.OldestStream = openHead.Stream
		aggregating.OldestSeq = openHead.Sequence
	}

	awaitingSend := BacklogStage{
		Stage:          StageAwaitingSend,
		Records:        counts.ReadyRecords,
		Batches:        counts.ReadyBatches,
		Bytes:          counts.ReadyBytes,
		BlockedStreams: blockedStreams,
	}
	if pressure != nil {
		fillWait(&awaitingSend, now, pressure.Sealed, pressure.Accepted)
		awaitingSend.OldestStream = pressure.Stream
		awaitingSend.OldestBatch = pressure.Batch
		awaitingSend.OldestSeq = pressure.FirstSequence
		awaitingSend.OldestSendable = pressure.Sendable
	}

	awaitingReceipt := BacklogStage{
		Stage:   StageAwaitingReceipt,
		Records: receiptRecords,
		Batches: receiptBatches,
		Bytes:   receiptBytes,
	}
	if receiptOldest != nil {
		fillWait(&awaitingReceipt, now, receiptOldest.FirstWrite, receiptOldest.Accepted)
		awaitingReceipt.OldestStream = receiptOldest.Stream
		awaitingReceipt.OldestBatch = receiptOldest.Batch
		awaitingReceipt.OldestSeq = receiptOldest.FirstSeq
	}

	stages := BacklogStages{
		Aggregating:     aggregating,
		AwaitingSend:    awaitingSend,
		AwaitingReceipt: awaitingReceipt,
	}
	report := newBacklogReport(now, "session", s.id, s.label, s.policy.Generation, stages, nil, nil)
	if detail {
		report.Streams = s.streamBacklog()
	}
	return report
}

func newBacklogReport(now time.Time, scope string, session uint64, label string, generation uint64, stages BacklogStages, streams []StreamBacklog, sessions []BacklogReport) BacklogReport {
	report := BacklogReport{
		At:              now,
		Scope:           scope,
		Session:         session,
		Label:           label,
		Generation:      generation,
		Stages:          stages,
		Streams:         streams,
		Sessions:        sessions,
		Aggregating:     stages.Aggregating,
		AwaitingSend:    stages.AwaitingSend,
		AwaitingReceipt: stages.AwaitingReceipt,
		Totals: BacklogTotals{
			Records: stages.Aggregating.Records + stages.AwaitingSend.Records + stages.AwaitingReceipt.Records,
			Batches: stages.Aggregating.Batches + stages.AwaitingSend.Batches + stages.AwaitingReceipt.Batches,
			Bytes:   stages.Aggregating.Bytes + stages.AwaitingSend.Bytes + stages.AwaitingReceipt.Bytes,
		},
	}
	// Aliases share the value fields; pointers are refreshed after the copy.
	report.Open = &report.Aggregating
	report.Ready = &report.AwaitingSend
	report.Sealed = &report.AwaitingSend
	report.InFlight = &report.AwaitingReceipt
	report.PendingAck = &report.AwaitingReceipt
	report.PendingReceipt = &report.AwaitingReceipt
	return report
}

// streamBacklog merges the accumulator's per-stream open/ready counters with
// the ledger's single active batch per stream. The accumulator retains one
// state row per stream name ever accepted, bounded by the stream limit.
func (s *session) streamBacklog() []StreamBacklog {
	views := s.queue.Streams()
	out := make([]StreamBacklog, 0, len(views))
	for _, view := range views {
		row := StreamBacklog{
			Stream:              view.Name,
			AwaitingSendRecords: view.ReadyRecords,
			AwaitingSendBatches: view.Ready,
		}
		if view.Open != nil {
			row.AggregatingRecords = view.Open.Records
			row.AggregatingBatches = 1
		}
		if pending := s.ledger.Stream(view.Name); pending != nil {
			row.AwaitingReceiptBatch = pending.Batch
			row.AwaitingReceiptRecords = int(pending.Last - pending.First + 1)
		}
		out = append(out, row)
	}
	return out
}

// Backlog returns the consistent report for one active session.
func (s *Server) Backlog(ctx context.Context, id uint64, detail bool) (BacklogReport, error) {
	view, err := s.Inspect(ctx, id, detail)
	if err != nil {
		return BacklogReport{}, err
	}
	return view.Backlog, nil
}

// BacklogAll fans one bounded snapshot out to every active session and merges
// the stages into a process-wide report. Each session snapshot is internally
// consistent at its own clock instant; the merged oldest wait is recomputed
// from the earliest stage timestamp across sessions.
func (s *Server) BacklogAll(ctx context.Context, detail bool) (BacklogReport, error) {
	s.mu.Lock()
	ids := make([]uint64, 0, len(s.connections))
	for id := range s.connections {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	reports := make([]BacklogReport, len(ids))
	var wg sync.WaitGroup
	var mu sync.Mutex
	for index, id := range ids {
		wg.Add(1)
		go func(index int, id uint64) {
			defer wg.Done()
			report, err := s.Backlog(ctx, id, detail)
			if err != nil {
				return
			}
			mu.Lock()
			reports[index] = report
			mu.Unlock()
		}(index, id)
	}
	wg.Wait()

	items := make([]BacklogReport, 0, len(ids))
	for _, report := range reports {
		if report.Session != 0 {
			items = append(items, report)
		}
	}
	if len(ids) > 0 && len(items) == 0 {
		return BacklogReport{}, errors.New("no session backlog snapshot could be collected")
	}

	now := s.clock.Now()
	stages := BacklogStages{
		Aggregating:     mergeStage(StageAggregating, now, items, func(r BacklogReport) BacklogStage { return r.Stages.Aggregating }),
		AwaitingSend:    mergeStage(StageAwaitingSend, now, items, func(r BacklogReport) BacklogStage { return r.Stages.AwaitingSend }),
		AwaitingReceipt: mergeStage(StageAwaitingReceipt, now, items, func(r BacklogReport) BacklogStage { return r.Stages.AwaitingReceipt }),
	}
	global := newBacklogReport(now, "global", 0, "", 0, stages, nil, items)
	return global, nil
}

// mergeStage sums scalar counters across session reports and selects the
// oldest occupant's timestamps and identity.
func mergeStage(name string, now time.Time, items []BacklogReport, pick func(BacklogReport) BacklogStage) BacklogStage {
	merged := BacklogStage{Stage: name}
	var oldestEntry, oldestRecord time.Time
	var hasEntry, hasRecord bool
	var owner *BacklogStage
	for i := range items {
		stage := pick(items[i])
		merged.Records += stage.Records
		merged.Batches += stage.Batches
		merged.Bytes += stage.Bytes
		merged.BlockedStreams += stage.BlockedStreams
		if stage.OldestAt != nil {
			entry := *stage.OldestAt
			if !hasEntry || entry.Before(oldestEntry) {
				oldestEntry = entry
				hasEntry = true
				owner = &stage
			}
		}
		if stage.OldestRecordAt != nil {
			recordAt := *stage.OldestRecordAt
			if !hasRecord || recordAt.Before(oldestRecord) {
				oldestRecord = recordAt
				hasRecord = true
			}
		}
	}
	if owner != nil && owner.OldestAt != nil {
		recordAt := oldestRecord
		if !hasRecord {
			recordAt = *owner.OldestRecordAt
		}
		fillWait(&merged, now, *owner.OldestAt, recordAt)
		merged.OldestStream = owner.OldestStream
		merged.OldestBatch = owner.OldestBatch
		merged.OldestSeq = owner.OldestSeq
		merged.OldestSendable = owner.OldestSendable
	}
	return merged
}

func (s *Server) backlogHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		policy.MethodError(w, "GET")
		return
	}
	query := r.URL.Query()
	detail := query.Get("detail") == "1"
	rawID := query.Get("session")
	if rawID == "" {
		rawID = query.Get("id")
	}
	if rawID != "" {
		id, err := strconv.ParseUint(rawID, 10, 64)
		if err != nil || id == 0 {
			policy.WriteJSON(w, http.StatusBadRequest, policy.HTTPError{
				Code: "id", Detail: "a positive session id is required",
			})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
		defer cancel()
		report, err := s.Backlog(ctx, id, detail)
		switch {
		case err == nil:
			policy.WriteJSON(w, http.StatusOK, report)
		case errors.Is(err, ErrSessionMissing):
			policy.WriteJSON(w, http.StatusNotFound, policy.HTTPError{Code: "session", Detail: err.Error()})
		default:
			policy.WriteJSON(w, http.StatusServiceUnavailable, policy.HTTPError{Code: "busy", Detail: err.Error()})
		}
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	report, err := s.BacklogAll(ctx, detail)
	if err != nil {
		policy.WriteJSON(w, http.StatusServiceUnavailable, policy.HTTPError{Code: "backlog", Detail: err.Error()})
		return
	}
	policy.WriteJSON(w, http.StatusOK, report)
}

// registerBacklogRoutes exposes the same report under the canonical path and
// the route vocabulary used by the rest of the runtime API.
func (s *Server) registerBacklogRoutes(mux *http.ServeMux) {
	for _, path := range []string{
		"/runtime/backlog",
		"/runtime/backlogs",
		"/runtime/backlog-report",
		"/runtime/report",
		"/runtime/queue",
		"/runtime/queues",
		"/runtime/queue-report",
		"/runtime/stages",
	} {
		mux.HandleFunc(path, s.backlogHTTP)
	}
}
