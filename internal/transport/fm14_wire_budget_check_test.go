package transport_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
	"flushmeter/internal/transport"
)

// fm14WireFrame is one raw data line captured from the wire together with its
// decoded envelope. Raw preserves the exact on-wire byte count (including the
// trailing newline and every escape expansion).
type fm14WireFrame struct {
	raw []byte
	msg transport.Message
}

// fm14WireHarness runs a single connection with a dedicated reader goroutine so
// that data frames produced while a burst is still being sent are classified
// and (optionally) acknowledged without interleaving client writes.
type fm14WireHarness struct {
	t        *testing.T
	p        *peer
	wmu      sync.Mutex
	mu       sync.Mutex
	frames   []fm14WireFrame
	receipts []transport.Message
	errors   []transport.Message
	controls []transport.Message
	readErr  error
	done     chan struct{}
}

func newFM14WireHarness(t *testing.T, r *rig, label string, autoAck bool) *fm14WireHarness {
	t.Helper()
	p := r.dial(t, label)
	h := &fm14WireHarness{t: t, p: p, done: make(chan struct{})}
	go h.readLoop(autoAck)
	return h
}

func (h *fm14WireHarness) send(value any) {
	h.t.Helper()
	h.wmu.Lock()
	defer h.wmu.Unlock()
	if err := h.p.conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		h.t.Fatal(err)
	}
	if err := json.NewEncoder(h.p.conn).Encode(value); err != nil {
		h.t.Fatalf("send: %v", err)
	}
}

func (h *fm14WireHarness) pub(stream string, seq uint64, payload string) {
	h.send(map[string]any{"op": "pub", "stream": stream, "seq": seq, "payload": payload})
}

func (h *fm14WireHarness) ack(msg transport.Message) {
	h.send(map[string]any{"op": "ack", "batch": msg.Batch, "last_seq": msg.Last})
}

func (h *fm14WireHarness) readLoop(autoAck bool) {
	defer close(h.done)
	// Block indefinitely; the test cleanup closes the connection.
	_ = h.p.conn.SetReadDeadline(time.Time{})
	for {
		line, err := h.p.reader.ReadBytes('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) && !fm14IsClosedConnErr(err) {
				h.mu.Lock()
				h.readErr = err
				h.mu.Unlock()
			}
			return
		}
		var msg transport.Message
		if err := json.Unmarshal(line, &msg); err != nil {
			h.t.Errorf("unmarshal wire line %q: %v", line, err)
			return
		}
		h.mu.Lock()
		switch msg.Type {
		case "data":
			h.frames = append(h.frames, fm14WireFrame{raw: append([]byte(nil), line...), msg: msg})
		case "receipt":
			h.receipts = append(h.receipts, msg)
		case "error":
			h.errors = append(h.errors, msg)
		default:
			h.controls = append(h.controls, msg)
		}
		h.mu.Unlock()
		if msg.Type == "data" && autoAck {
			h.ack(msg)
		}
	}
}

func fm14IsClosedConnErr(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return strings.Contains(err.Error(), "use of closed network connection")
}

func (h *fm14WireHarness) snapshot() ([]fm14WireFrame, []transport.Message, []transport.Message, []transport.Message) {
	h.mu.Lock()
	defer h.mu.Unlock()
	frames := append([]fm14WireFrame(nil), h.frames...)
	receipts := append([]transport.Message(nil), h.receipts...)
	errs := append([]transport.Message(nil), h.errors...)
	controls := append([]transport.Message(nil), h.controls...)
	return frames, receipts, errs, controls
}

func (h *fm14WireHarness) waitUntil(timeout time.Duration, pred func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return pred()
}

// fm14EscapingPayload builds a record whose JSON encoding expands well beyond its
// logical length: quotes and backslashes double, while LF and TAB use short
// escapes and other controls use \u00XX. Each individual frame still fits
// the test budget chosen below.
func fm14EscapingPayload(i int) string {
	unit := "a\"\\\n\t" // a, quote, backslash, LF, TAB (5 runes/bytes)
	return strings.Repeat(unit, 8) + fmt.Sprintf("-%02d", i)
}

func fm14WireBudgetConfig(batchBytes int) policy.Config {
	cfg := policy.DefaultConfig()
	cfg.Default.Mode = policy.Deadline
	cfg.Default.WindowMS = 10_000
	cfg.Default.MaxAgeMS = 10_000
	cfg.Default.BatchRecords = 64
	cfg.Default.BatchBytes = batchBytes
	cfg.Default.AckMS = 1_500
	cfg.Default.MaxRetries = 2
	return cfg
}

// TestFM14WireByteBudgetSplitsEscapedBatch verifies that a burst of records with
// escape-heavy content is split into frames whose ACTUAL on-wire length
// (envelope markers plus newline included) never exceeds the configured
// batch_bytes budget, and that the split pieces cover the stream sequence in
// order with matching payloads and per-frame receipts.
func TestFM14WireByteBudgetSplitsEscapedBatch(t *testing.T) {
	const budget = 512
	const n = 16
	r := start(t, fm14WireBudgetConfig(budget), transport.DefaultOptions())
	h := newFM14WireHarness(t, r, "wire-split", true)

	payloads := make([]string, n)
	for i := range payloads {
		payloads[i] = fm14EscapingPayload(i + 1)
		h.pub("wire.stream", uint64(i+1), payloads[i])
	}
	h.send(map[string]any{"op": "flush", "stream": "wire.stream"})

	// All records must appear exactly once across the split frames and the
	// session must reach quiescence after the automatic acknowledgements.
	ok := h.waitUntil(5*time.Second, func() bool {
		frames, receipts, _, _ := h.snapshot()
		records := 0
		for _, f := range frames {
			records += len(f.msg.Records)
		}
		return records == n && len(receipts) >= len(frames) && len(frames) > 1
	})
	if !ok {
		frames, receipts, errs, _ := h.snapshot()
		t.Fatalf("split drain incomplete: frames=%d receipts=%d errors=%+v", len(frames), len(receipts), errs)
	}
	view := r.inspect(t, h.p.session)
	if view.Queue.Records() != 0 || view.Receipt.Active != 0 {
		t.Fatalf("session did not drain: queue=%+v receipt active=%d", view.Queue, view.Receipt.Active)
	}

	frames, receipts, errs, _ := h.snapshot()
	if len(errs) != 0 {
		t.Fatalf("unexpected protocol errors: %+v", errs)
	}
	if len(frames) < 2 {
		t.Fatalf("expected the burst to split into multiple frames, got %d", len(frames))
	}

	nextSeq := uint64(1)
	confirmedBatches := make(map[uint64]bool)
	for index, frame := range frames {
		rawLen := len(frame.raw)
		if rawLen > budget {
			t.Fatalf("frame %d batch=%d is %d wire bytes, over budget %d: %s", index, frame.msg.Batch, rawLen, budget, frame.raw)
		}
		if frame.raw[len(frame.raw)-1] != '\n' {
			t.Fatalf("frame %d missing trailing newline", index)
		}
		if frame.msg.Type != "data" || frame.msg.Stream != "wire.stream" {
			t.Fatalf("frame %d wrong envelope: %+v", index, frame.msg)
		}
		if frame.msg.First != nextSeq {
			t.Fatalf("frame %d starts at seq %d, expected %d (order gap)", index, frame.msg.First, nextSeq)
		}
		if len(frame.msg.Records) == 0 {
			t.Fatalf("frame %d has no records", index)
		}
		for j, rec := range frame.msg.Records {
			wantSeq := nextSeq + uint64(j)
			if rec.Sequence != wantSeq {
				t.Fatalf("frame %d record %d seq=%d want %d", index, j, rec.Sequence, wantSeq)
			}
			if rec.Payload != payloads[wantSeq-1] {
				t.Fatalf("frame %d seq %d payload content changed across split", index, wantSeq)
			}
		}
		last := frame.msg.Last
		if last != frame.msg.Records[len(frame.msg.Records)-1].Sequence {
			t.Fatalf("frame %d last_seq mismatch: %+v", index, frame.msg)
		}
		nextSeq = last + 1
		confirmedBatches[frame.msg.Batch] = false
	}
	if nextSeq != n+1 {
		t.Fatalf("split frames cover sequences through %d, want %d", nextSeq-1, n)
	}
	for _, reply := range receipts {
		if reply.Outcome != receipt.Accepted {
			t.Fatalf("receipt for batch %d outcome %s: %+v", reply.Batch, reply.Outcome, reply)
		}
		if _, known := confirmedBatches[reply.Batch]; !known {
			t.Fatalf("receipt batch %d does not match any split frame", reply.Batch)
		}
		confirmedBatches[reply.Batch] = true
	}
	for batch, confirmed := range confirmedBatches {
		if !confirmed {
			t.Fatalf("split batch %d was not acknowledged", batch)
		}
	}

	// Every captured line must be exactly the canonical JSON frame encoding,
	// and its size is the same yardstick the packer used.
	for _, frame := range frames {
		expected := transport.Message{
			Type: "data", Stream: frame.msg.Stream, Batch: frame.msg.Batch,
			Generation: frame.msg.Generation, First: frame.msg.First, Last: frame.msg.Last,
			Attempt: frame.msg.Attempt, Cause: frame.msg.Cause, Records: frame.msg.Records,
		}
		packet, err := json.Marshal(expected)
		if err != nil {
			t.Fatal(err)
		}
		if string(append(packet, '\n')) != string(frame.raw) {
			t.Fatalf("captured wire line differs from canonical encoding for batch %d", frame.msg.Batch)
		}
	}
}

// TestFM14WireBudgetRejectsOversizeRecordAndReusesSequence covers the explicit
// single-record rejection: an escaping payload whose lone frame exceeds the
// budget gets an error carrying the rejected sequence, the sequence is not
// consumed, and a compliant record submitted with the same sequence succeeds.
func TestFM14WireBudgetRejectsOversizeRecordAndReusesSequence(t *testing.T) {
	const budget = 512
	r := start(t, fm14WireBudgetConfig(budget), transport.DefaultOptions())
	h := newFM14WireHarness(t, r, "wire-reject", true)

	oversize := strings.Repeat(`"`, 400) // 400 quote chars -> 800 escaped wire bytes
	h.pub("budget", 1, oversize)
	if !h.waitUntil(2*time.Second, func() bool {
		_, _, errs, _ := h.snapshot()
		return len(errs) == 1
	}) {
		_, _, errs, _ := h.snapshot()
		t.Fatalf("expected one rejection error, got %+v", errs)
	}
	_, _, errs, _ := h.snapshot()
	refusal := errs[0]
	if refusal.Code != aggregate.CodeFrameLimit {
		t.Fatalf("refusal code=%q want %q (detail=%q)", refusal.Code, aggregate.CodeFrameLimit, refusal.Detail)
	}
	if refusal.Expected != 1 || refusal.Stream != "budget" {
		t.Fatalf("refusal must return the unconsumed sequence and stream: %+v", refusal)
	}
	errorCountBeforeResubmit := len(errs)

	// The same sequence number with a compliant payload must be accepted.
	h.pub("budget", 1, "ok")
	h.send(map[string]any{"op": "flush", "stream": "budget"})
	if !h.waitUntil(3*time.Second, func() bool {
		frames, receipts, _, _ := h.snapshot()
		return len(frames) == 1 && len(receipts) == 1
	}) {
		frames, receipts, errs2, _ := h.snapshot()
		t.Fatalf("same-seq resubmit did not complete: frames=%+v receipts=%+v errs=%+v", frames, receipts, errs2)
	}
	frames, receipts, errs2, _ := h.snapshot()
	if len(errs2) != errorCountBeforeResubmit {
		t.Fatalf("resubmit produced new errors: %+v", errs2[errorCountBeforeResubmit:])
	}
	frame := frames[0]
	if len(frame.raw) > budget {
		t.Fatalf("compliant frame is %d bytes over %d", len(frame.raw), budget)
	}
	if frame.msg.First != 1 || frame.msg.Last != 1 || len(frame.msg.Records) != 1 || frame.msg.Records[0].Payload != "ok" {
		t.Fatalf("unexpected resubmitted frame: %+v", frame.msg)
	}
	if receipts[0].Outcome != receipt.Accepted || receipts[0].Batch != frame.msg.Batch {
		t.Fatalf("resubmit receipt: %+v", receipts[0])
	}

	rep, found := r.samples.Report(r.clock.Now(), h.p.session, "", false)
	if !found || rep.Totals.RejectedRecords < 1 {
		t.Fatalf("rejection not counted: found=%v report=%+v", found, rep.Totals)
	}
}

// TestFM14WireSplitRetryKeepsBatchAndContent verifies that a retry of one split
// piece reuses the piece's original batch id and exact records, while the
// remaining split pieces continue in stream order after confirmation.
func TestFM14WireSplitRetryKeepsBatchAndContent(t *testing.T) {
	cfg := fm14WireBudgetConfig(384)
	cfg.Default.AckMS = 30
	cfg.Default.MaxRetries = 1
	r := start(t, cfg, transport.DefaultOptions())
	h := newFM14WireHarness(t, r, "wire-retry", false)

	// Six escape-heavy records; the packer splits them into several frames.
	for i := 1; i <= 6; i++ {
		h.pub("retry.stream", uint64(i), fm14EscapingPayload(i))
	}

	if !h.waitUntil(2*time.Second, func() bool {
		frames, _, _, _ := h.snapshot()
		return len(frames) >= 1
	}) {
		t.Fatal("first split frame never arrived")
	}
	frames, _, _, _ := h.snapshot()
	first := frames[0].msg
	if first.Attempt != 1 || first.Stream != "retry.stream" {
		t.Fatalf("unexpected first frame: %+v", first)
	}
	if len(first.Records) < 1 {
		t.Fatal("first frame empty")
	}
	firstRaw := frames[0].raw
	if len(firstRaw) > 384 {
		t.Fatalf("first frame %d bytes over budget", len(firstRaw))
	}

	// Let the acknowledgement deadline mature on the manual clock.
	r.clock.Advance(30 * time.Millisecond)
	if !h.waitUntil(2*time.Second, func() bool {
		frames, _, _, _ := h.snapshot()
		if len(frames) < 2 {
			return false
		}
		return frames[1].msg.Attempt == 2 && frames[1].msg.Batch == first.Batch
	}) {
		frames, _, _, readErr := h.snapshot()
		t.Fatalf("retry did not arrive: frames=%+v readErr=%v", frames, readErr)
	}
	frames, _, _, _ = h.snapshot()
	retry := frames[1].msg
	if retry.Batch != first.Batch {
		t.Fatalf("retry changed batch: first=%d retry=%d", first.Batch, retry.Batch)
	}
	if retry.First != first.First || retry.Last != first.Last {
		t.Fatalf("retry changed range: %+v vs %+v", retry, first)
	}
	if len(retry.Records) != len(first.Records) {
		t.Fatalf("retry changed record count: %d vs %d", len(retry.Records), len(first.Records))
	}
	for i := range first.Records {
		if retry.Records[i] != first.Records[i] {
			t.Fatalf("retry record %d content changed: %+v vs %+v", i, retry.Records[i], first.Records[i])
		}
	}
	if len(frames[1].raw) > 384 {
		t.Fatalf("retry frame %d bytes over budget", len(frames[1].raw))
	}

	// Confirm the retried piece; its receipt must reference the same batch.
	h.ack(retry)
	if !h.waitUntil(2*time.Second, func() bool {
		_, receipts, _, _ := h.snapshot()
		for _, reply := range receipts {
			if reply.Batch == first.Batch && reply.Outcome == receipt.Accepted {
				return true
			}
		}
		return false
	}) {
		_, receipts, _, _ := h.snapshot()
		t.Fatalf("retry confirmation missing: %+v", receipts)
	}
}

// TestFM14WireBudgetRejectionUsesStandardPeer is the synchronous counterpart of
// the rejection flow using the repository's plain peer helper, mirroring the
// existing sequence-refusal test style.
func TestFM14WireBudgetRejectionUsesStandardPeer(t *testing.T) {
	cfg := fm14WireBudgetConfig(256)
	r := start(t, cfg, transport.DefaultOptions())
	p := r.dial(t, "wire-sync")
	p.pub("plain", 1, strings.Repeat("\\", 300)) // 300 backslashes -> 600 escaped bytes
	refusal := p.read("error")
	if refusal.Code != aggregate.CodeFrameLimit || refusal.Expected != 1 {
		t.Fatalf("refusal: %+v", refusal)
	}
	p.pub("plain", 1, `safe"ok`)
	p.send(map[string]any{"op": "flush", "stream": "plain"})
	if flush := p.read("flushed"); flush.SealedBatches != 1 {
		t.Fatalf("flush: %+v", flush)
	}
	data := p.read("data")
	if data.First != 1 || data.Last != 1 || data.Records[0].Payload != `safe"ok` {
		t.Fatalf("reused-seq frame: %+v", data)
	}
	if answer := p.answer("ack", data); answer.Outcome != receipt.Accepted {
		t.Fatalf("ack: %+v", answer)
	}
	p.barrier("done")
}
