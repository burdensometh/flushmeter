package transport_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
	"flushmeter/internal/transport"
)

func (p *peer) pause(stream string) transport.Message {
	p.t.Helper()
	p.send(map[string]any{"op": "pause", "stream": stream})
	return p.read("paused")
}

func (p *peer) resume(stream string) transport.Message {
	p.t.Helper()
	p.send(map[string]any{"op": "resume", "stream": stream})
	return p.read("resumed")
}

func singleRecordConfig() policy.Config {
	config := policy.DefaultConfig()
	config.Default.BatchRecords = 1
	config.Default.AckMS = 30
	return config
}

// expectBatch reads the next data frame and asserts its stream/sequence range.
func (p *peer) expectBatch(stream string, first, last uint64) transport.Message {
	p.t.Helper()
	message := p.read("data")
	if message.Stream != stream || message.First != first || message.Last != last {
		p.t.Fatalf("expected %s [%d..%d], got %+v", stream, first, last, message)
	}
	return message
}

func TestPauseStopsTargetStreamButOtherStreamsFlow(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	p := r.dial(t, "relay")

	p.pub("held", 1, "h1")
	first := p.expectBatch("held", 1, 1)
	if notice := p.pause("held"); notice.Stream != "held" || notice.Type != "paused" {
		t.Fatalf("pause notice: %+v", notice)
	}

	// The batch already sent before the pause stays confirmable.
	if answer := p.answer("ack", first); answer.Outcome != receipt.Accepted {
		t.Fatalf("in-flight batch could not confirm: %+v", answer)
	}

	// Records accepted after the pause still queue within the normal limits.
	p.pub("held", 2, "h2")
	p.pub("held", 3, "h3")
	p.barrier("queued-while-paused")
	runtime := r.inspect(t, p.session)
	if len(runtime.PausedStreams) != 1 || runtime.PausedStreams[0] != "held" {
		t.Fatalf("paused streams not observed: %+v", runtime.PausedStreams)
	}
	if runtime.Queue.ReadyRecords != 2 {
		t.Fatalf("paused records did not queue: %+v", runtime.Queue)
	}
	if runtime.Receipt.Active != 0 {
		t.Fatalf("paused stream started a new batch: %+v", runtime.Receipt)
	}

	// Another stream on the same connection keeps sending and confirming.
	p.pub("moving", 1, "m1")
	moving := p.expectBatch("moving", 1, 1)
	if answer := p.answer("ack", moving); answer.Outcome != receipt.Accepted {
		t.Fatalf("other stream confirmation: %+v", answer)
	}
	// The held stream's backlog is still entirely queued; moving has confirmed.
	if view := r.inspect(t, p.session); view.Queue.ReadyRecords != 2 || view.Receipt.Active != 0 {
		t.Fatalf("other stream disturbed the held backlog: %+v", view)
	}

	// Resume drains the backlog in original stream order. Each batch must
	// terminate before the next one in the same stream can be sent.
	if notice := p.resume("held"); notice.Type != "resumed" {
		t.Fatalf("resume notice: %+v", notice)
	}
	second := p.expectBatch("held", 2, 2)
	p.answer("ack", second)
	third := p.expectBatch("held", 3, 3)
	if third.Batch <= second.Batch {
		t.Fatalf("backlog suffix reused a batch id: %d then %d", second.Batch, third.Batch)
	}
	p.answer("ack", third)

	p.pub("held", 4, "h4")
	fourth := p.expectBatch("held", 4, 4)
	p.answer("ack", fourth)
	p.barrier("drained")
	if view := r.inspect(t, p.session); len(view.PausedStreams) != 0 || view.Queue.Records() != 0 {
		t.Fatalf("session did not settle: %+v", view)
	}
}

func TestPauseHoldsRetryUntilResumeWithoutDuplication(t *testing.T) {
	config := singleRecordConfig()
	config.Default.MaxRetries = 3
	r := start(t, config, transport.DefaultOptions())
	p := r.dial(t, "relay")

	// Build an in-flight batch on the target stream, then pause.
	p.pub("held", 1, "h1")
	first := p.expectBatch("held", 1, 1)
	p.pause("held")

	// Let its retry deadline fire while paused: the retry is parked, not sent.
	r.clock.Advance(31 * time.Millisecond)
	p.barrier("deadline-fired")
	view := r.inspect(t, p.session)
	if len(view.PausedStreams) != 1 || view.Receipt.Active != 1 {
		t.Fatalf("retry was not held in flight: %+v", view)
	}

	// A nack during the pause cannot write either; it only records the request.
	p.send(map[string]any{"op": "nack", "batch": first.Batch, "last_seq": first.Last})
	if reply := p.read("receipt"); reply.Outcome != receipt.RetryQueued {
		t.Fatalf("nack during pause: %+v", reply)
	}

	p.resume("held")
	retry := p.read("data")
	if retry.Batch != first.Batch || retry.Attempt != 2 || retry.First != 1 {
		t.Fatalf("retry lost identity or ordering: %+v", retry)
	}
	if answer := p.answer("ack", retry); answer.Outcome != receipt.Accepted {
		t.Fatalf("retry confirmation: %+v", answer)
	}
	// Repeated acknowledgment stays a duplicate rather than a second send.
	if answer := p.answer("ack", retry); answer.Outcome != receipt.Duplicate {
		t.Fatalf("duplicate handling after resume: %+v", answer)
	}
	// No further frame should follow: the only batch has terminated twice.
	view = r.inspect(t, p.session)
	if view.Receipt.Active != 0 || view.Queue.Records() != 0 {
		t.Fatalf("unexpected remaining work: %+v", view)
	}
}

func TestRepeatedPauseAndResumeAreIdempotent(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	p := r.dial(t, "relay")

	if n := p.pause("held"); n.Type != "paused" {
		t.Fatalf("first pause: %+v", n)
	}
	if n := p.pause("held"); n.Type != "paused" {
		t.Fatalf("second pause: %+v", n)
	}
	// Resuming a stream that was never paused is also a harmless no-op.
	if n := p.resume("other"); n.Type != "resumed" || n.Stream != "other" {
		t.Fatalf("resume unknown stream: %+v", n)
	}
	if view := r.inspect(t, p.session); len(view.PausedStreams) != 1 {
		t.Fatalf("repeated pause changed state: %+v", view.PausedStreams)
	}

	p.pub("held", 1, "h1")
	p.barrier("accepted")
	if view := r.inspect(t, p.session); view.Queue.ReadyRecords != 1 || view.Receipt.Active != 0 {
		t.Fatalf("paused record should queue without sending: %+v", view)
	}

	if n := p.resume("held"); n.Type != "resumed" {
		t.Fatalf("resume: %+v", n)
	}
	only := p.expectBatch("held", 1, 1)
	// Resume again after the backlog already drained: still one batch only.
	if n := p.resume("held"); n.Type != "resumed" {
		t.Fatalf("repeat resume: %+v", n)
	}
	p.answer("ack", only)
	p.barrier("settled")
	if view := r.inspect(t, p.session); view.Receipt.Active != 0 || view.Queue.Records() != 0 {
		t.Fatalf("idempotent control left work behind: %+v", view)
	}
}

func TestAckWhilePausedClearsHeldRetry(t *testing.T) {
	config := singleRecordConfig()
	config.Default.MaxRetries = 3
	r := start(t, config, transport.DefaultOptions())
	p := r.dial(t, "relay")

	p.pub("held", 1, "h1")
	first := p.expectBatch("held", 1, 1)
	p.pause("held")

	// Fire the retry deadline while paused so the batch gets parked.
	r.clock.Advance(31 * time.Millisecond)
	p.barrier("deadline-fired")
	if view := r.inspect(t, p.session); view.Receipt.Active != 1 {
		t.Fatalf("batch should remain in flight while parked: %+v", view)
	}

	// The parked batch is confirmed before resume: it must terminate cleanly
	// and leave no parked retry behind to be re-sent later.
	if answer := p.answer("ack", first); answer.Outcome != receipt.Accepted {
		t.Fatalf("ack of parked batch: %+v", answer)
	}
	p.resume("held")
	p.barrier("resumed")
	if view := r.inspect(t, p.session); view.Receipt.Active != 0 || view.Queue.Records() != 0 {
		t.Fatalf("terminated parked batch left state behind: %+v", view)
	}
	// New work on the resumed stream flows normally and exactly once.
	p.pub("held", 2, "h2")
	second := p.expectBatch("held", 2, 2)
	p.answer("ack", second)
	p.barrier("settled")
	if view := r.inspect(t, p.session); view.Receipt.Counters.Retries != 0 {
		t.Fatalf("parked batch was retried after its ack: %+v", view.Receipt.Counters)
	}
}

func TestResumePreservesOriginalStreamOrderWithInterleaving(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	p := r.dial(t, "relay")

	// Pause two streams, then interleave records across them while a third
	// stream keeps moving.
	p.pause("alpha")
	p.pause("beta")
	for seq := uint64(1); seq <= 3; seq++ {
		p.pub("alpha", seq, fmt.Sprintf("a%d", seq))
		p.pub("beta", seq, fmt.Sprintf("b%d", seq))
		p.pub("gamma", seq, fmt.Sprintf("g%d", seq))
	}

	// Gamma's three batches flow and confirm during the pause. Data frames are
	// read before any ping barrier whose pong would queue behind them.
	for seq := uint64(1); seq <= 3; seq++ {
		batch := p.expectBatch("gamma", seq, seq)
		p.answer("ack", batch)
	}
	p.barrier("all-settled")
	held := r.inspect(t, p.session)
	if held.Queue.ReadyRecords != 6 || held.Receipt.Active != 0 {
		t.Fatalf("alpha/beta must stay fully queued: %+v", held.Queue)
	}

	// Resume alpha: its three batches leave strictly in order, one per ack.
	p.resume("alpha")
	for seq := uint64(1); seq <= 3; seq++ {
		batch := p.expectBatch("alpha", seq, seq)
		p.answer("ack", batch)
	}
	// Beta is still paused and has not leaked.
	if view := r.inspect(t, p.session); view.Queue.ReadyRecords != 3 || len(view.PausedStreams) != 1 {
		t.Fatalf("beta leaked before resume: %+v", view)
	}

	p.resume("beta")
	for seq := uint64(1); seq <= 3; seq++ {
		batch := p.expectBatch("beta", seq, seq)
		p.answer("ack", batch)
	}
	p.barrier("settled")
	if view := r.inspect(t, p.session); view.Queue.Records() != 0 || len(view.PausedStreams) != 0 {
		t.Fatalf("interleaved resume did not settle: %+v", view)
	}
}

func TestFlushWhilePausedSealsButDoesNotSend(t *testing.T) {
	config := policy.DefaultConfig() // larger batches so sealing needs a flush
	config.Default.BatchRecords = 8
	r := start(t, config, transport.DefaultOptions())
	p := r.dial(t, "relay")

	p.pause("held")
	p.pub("held", 1, "a")
	p.pub("held", 2, "b")
	p.barrier("accepted")
	if view := r.inspect(t, p.session); view.Queue.OpenRecords != 2 || view.Queue.ReadyRecords != 0 {
		t.Fatalf("records should sit in the open batch: %+v", view.Queue)
	}

	// A flush during the pause seals the open batch; it stays queued, unsent.
	p.send(map[string]any{"op": "flush", "stream": "held"})
	if flushed := p.read("flushed"); flushed.SealedBatches != 1 {
		t.Fatalf("flush seal: %+v", flushed)
	}
	if view := r.inspect(t, p.session); view.Queue.ReadyBatches != 1 || view.Receipt.Active != 0 {
		t.Fatalf("sealed batch leaked out while paused: %+v", view)
	}

	p.resume("held")
	batch := p.expectBatch("held", 1, 2)
	if batch.Cause != aggregate.CauseManual {
		t.Fatalf("seal cause lost: %+v", batch)
	}
	p.answer("ack", batch)
	p.barrier("settled")
}

func TestPauseHonorsStreamLimit(t *testing.T) {
	opts := transport.DefaultOptions()
	opts.Aggregate.Streams = 2
	r := start(t, singleRecordConfig(), opts)
	p := r.dial(t, "relay")

	p.pause("one")
	p.pause("two")
	// The third distinct paused stream exceeds the configured stream limit.
	p.send(map[string]any{"op": "pause", "stream": "three"})
	if err := p.read("error"); err.Code != "stream_limit" {
		t.Fatalf("expected stream_limit error, got %+v", err)
	}
	// Re-pausing an existing stream still succeeds despite the limit.
	if n := p.pause("one"); n.Type != "paused" {
		t.Fatalf("repeat pause rejected at limit: %+v", n)
	}
	if view := r.inspect(t, p.session); len(view.PausedStreams) != 2 {
		t.Fatalf("limit enforcement changed pause set: %+v", view.PausedStreams)
	}
}

func TestExhaustedRetryWhilePausedReportsTerminalOnResume(t *testing.T) {
	config := singleRecordConfig()
	config.Default.MaxRetries = 0
	r := start(t, config, transport.DefaultOptions())
	p := r.dial(t, "relay")

	p.pub("held", 1, "h1")
	first := p.expectBatch("held", 1, 1)
	p.pause("held")

	// With MaxRetries=0 the first due retry is exhausted. While paused it is
	// parked rather than emitted.
	r.clock.Advance(31 * time.Millisecond)
	p.barrier("deadline-fired")

	p.resume("held")
	// The re-armed deadline now resolves to a terminal delivery, not a resend.
	delivery := p.read("delivery")
	if delivery.Batch != first.Batch || delivery.State != receipt.Exhausted {
		t.Fatalf("expected exhausted delivery, got %+v", delivery)
	}
	p.barrier("settled")
	if view := r.inspect(t, p.session); view.Receipt.Active != 0 {
		t.Fatalf("exhausted batch stayed active: %+v", view)
	}
}

func TestStatusReportsPausedStream(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	p := r.dial(t, "relay")
	p.pause("quiet")
	p.send(map[string]any{"op": "status", "stream": "quiet"})
	status := p.read("status")
	if status.Progress == nil || !status.Progress.StreamPaused {
		t.Fatalf("status missing pause flag: %+v", status)
	}
	p.resume("quiet")
	p.send(map[string]any{"op": "status", "stream": "quiet"})
	status = p.read("status")
	if status.Progress == nil || status.Progress.StreamPaused {
		t.Fatalf("status still paused after resume: %+v", status)
	}
}

func TestPauseRejectsInvalidStream(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	p := r.dial(t, "relay")
	p.send(map[string]any{"op": "pause"})
	if err := p.read("error"); err.Code != "stream" {
		t.Fatalf("pause without stream: %+v", err)
	}
	p.send(map[string]any{"op": "resume", "stream": "bad/name"})
	if err := p.read("error"); err.Code != "stream" {
		t.Fatalf("resume with bad name: %+v", err)
	}
	p.barrier("recovered")
}

func (r *rig) controlAction(t *testing.T, session uint64, op, stream string) (int, transport.ActionView) {
	t.Helper()
	mux := http.NewServeMux()
	r.server.RegisterHTTP(mux)
	req := httptest.NewRequest(http.MethodPost,
		fmt.Sprintf("/runtime/sessions/%d/%s?stream=%s", session, op, url.QueryEscape(stream)), nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	var view transport.ActionView
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
	}
	return rec.Code, view
}

func TestControlPlanePauseAndResume(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	p := r.dial(t, "relay")

	p.pub("held", 1, "h1")
	first := p.expectBatch("held", 1, 1)

	code, paused := r.controlAction(t, p.session, "pause", "held")
	if code != http.StatusOK || !paused.StateChanged || !paused.StreamPaused {
		t.Fatalf("control pause: %d %+v", code, paused)
	}
	// Repeating the control pause reports no state change.
	if code, again := r.controlAction(t, p.session, "pause", "held"); code != http.StatusOK || again.StateChanged {
		t.Fatalf("idempotent control pause: %d %+v", code, again)
	}
	if view := r.inspect(t, p.session); len(view.PausedStreams) != 1 {
		t.Fatalf("control pause not visible: %+v", view.PausedStreams)
	}

	p.pub("held", 2, "h2")
	p.barrier("queued")
	if view := r.inspect(t, p.session); view.Queue.ReadyRecords != 1 || view.Receipt.Active != 1 {
		t.Fatalf("control pause did not hold output: %+v", view)
	}
	// The pre-pause in-flight batch is still confirmable.
	if answer := p.answer("ack", first); answer.Outcome != receipt.Accepted {
		t.Fatalf("in-flight confirm under control pause: %+v", answer)
	}

	code, resumed := r.controlAction(t, p.session, "resume", "held")
	if code != http.StatusOK || !resumed.StateChanged || resumed.StreamPaused {
		t.Fatalf("control resume: %d %+v", code, resumed)
	}
	second := p.expectBatch("held", 2, 2)
	p.answer("ack", second)
	p.barrier("settled")
	if view := r.inspect(t, p.session); len(view.PausedStreams) != 0 || view.Queue.Records() != 0 {
		t.Fatalf("control resume did not drain: %+v", view)
	}
}

func TestControlPlaneActionRejectsUnknownSession(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	if code, _ := r.controlAction(t, 9999, "pause", "held"); code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing session, got %d", code)
	}
}

func TestControlPlaneActionRejectsBadOperation(t *testing.T) {
	r := start(t, singleRecordConfig(), transport.DefaultOptions())
	p := r.dial(t, "relay")
	mux := http.NewServeMux()
	r.server.RegisterHTTP(mux)
	req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/runtime/sessions/%d/pause", p.session), nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("pause without stream should be 400, got %d: %s", rec.Code, rec.Body)
	}
}
