package transport_test

import (
	"testing"

	"flushmeter/internal/receipt"
)

// TestFM20PermanentRejectionEndToEnd drives the public TCP protocol with a
// manual clock and BatchRecords=1 so every publish becomes its own frame. It
// covers the two rejection classes, all accepted classification spellings,
// immediate settlement/queryability, immutability under late receipts, and
// ordered continuation of the same stream.
func TestFM20PermanentRejectionEndToEnd(t *testing.T) {
	cfg := fm20Config()
	r := start(t, cfg, fm20Options())
	p := r.dial(t, "fm20-peer")

	// --- Canonical permanent rejection on the ordered stream ---------------
	p.pub("ordered", 1, "one")
	first := p.read("data")
	if first.Stream != "ordered" || first.First != 1 || first.Last != 1 {
		t.Fatalf("unexpected first frame: %+v", first)
	}
	p.send(map[string]any{
		"op": "nack", "batch": first.Batch, "last_seq": first.Last, "reason": "permanent",
	})
	rejected := p.read("receipt")
	if rejected.Outcome != receipt.Rejected || rejected.State != receipt.Rejected {
		t.Fatalf("permanent receipt: outcome=%q state=%q", rejected.Outcome, rejected.State)
	}
	if !rejected.Permanent || rejected.RejectionClass != string(receipt.ClassPermanent) ||
		rejected.Reason != "permanent" || rejected.Rejection != string(receipt.ClassPermanent) {
		t.Fatalf("permanent receipt lacks classification evidence: %+v", rejected)
	}

	// The rejection is immediately queryable through the status command.
	p.send(map[string]any{"op": "status", "batch": first.Batch})
	status := p.read("status")
	if status.Progress == nil || status.Progress.Lookup == nil || status.Progress.Lookup.Terminal == nil {
		t.Fatalf("status did not retain terminal result: %+v", status.Progress)
	}
	terminal := status.Progress.Lookup.Terminal
	if terminal.State != receipt.Rejected || terminal.RejectionClass != receipt.ClassPermanent ||
		terminal.Reason != "permanent" || terminal.Records != 1 {
		t.Fatalf("queryable rejection result wrong: %+v", terminal)
	}

	// Late success ack and a duplicate permanent nack must not flip the verdict.
	p.send(map[string]any{"op": "ack", "batch": first.Batch, "last_seq": first.Last})
	lateAck := p.read("receipt")
	if lateAck.Outcome != receipt.Terminal || lateAck.State != receipt.Rejected {
		t.Fatalf("late ack mutated settlement: %+v", lateAck)
	}
	p.send(map[string]any{
		"op": "nack", "batch": first.Batch, "last_seq": first.Last, "reason": "permanent",
	})
	dupNack := p.read("receipt")
	if dupNack.Outcome != receipt.Terminal || dupNack.State != receipt.Rejected {
		t.Fatalf("duplicate nack mutated settlement: %+v", dupNack)
	}

	// The same stream continues in order: seq 2 is delivered as a NEW batch
	// and must not be a retry of the rejected batch.
	p.pub("ordered", 2, "two")
	second := p.read("data")
	if second.Stream != "ordered" || second.First != 2 || second.Last != 2 || second.Batch == first.Batch {
		t.Fatalf("ordered suffix not delivered in order: %+v", second)
	}
	if answer := p.answer("ack", second); answer.Outcome != receipt.Accepted {
		t.Fatalf("suffix confirmation: %+v", answer)
	}

	// --- Legacy reason-less nack still retries -----------------------------
	p.pub("legacy", 1, "legacy-one")
	legacyFrame := p.read("data")
	legacyReply := p.answer("nack", legacyFrame)
	if legacyReply.Outcome != receipt.RetryQueued {
		t.Fatalf("legacy nack should queue retry: %+v", legacyReply)
	}
	legacyRetry := p.read("data")
	if legacyRetry.Batch != legacyFrame.Batch || legacyRetry.Attempt != 2 ||
		legacyRetry.Records[0].Payload != "legacy-one" {
		t.Fatalf("legacy retry wrong: %+v", legacyRetry)
	}
	if answer := p.answer("ack", legacyRetry); answer.Outcome != receipt.Accepted {
		t.Fatalf("legacy retry confirmation: %+v", answer)
	}

	// --- Explicit temporary reason still retries ---------------------------
	p.pub("temp", 1, "temp-one")
	tempFrame := p.read("data")
	p.send(map[string]any{
		"op": "nack", "batch": tempFrame.Batch, "last_seq": tempFrame.Last, "reason": "temporary",
	})
	tempReply := p.read("receipt")
	if tempReply.Outcome != receipt.RetryQueued {
		t.Fatalf("temporary nack should queue retry: %+v", tempReply)
	}
	tempRetry := p.read("data")
	if tempRetry.Batch != tempFrame.Batch || tempRetry.Attempt != 2 {
		t.Fatalf("temporary retry wrong: %+v", tempRetry)
	}
	if answer := p.answer("ack", tempRetry); answer.Outcome != receipt.Accepted {
		t.Fatalf("temporary retry confirmation: %+v", answer)
	}

	// --- Unknown reason defaults to retry (forward compatibility) ----------
	p.pub("unknown-reason", 1, "u")
	unknownFrame := p.read("data")
	p.send(map[string]any{
		"op": "nack", "batch": unknownFrame.Batch, "last_seq": unknownFrame.Last,
		"reason": "downstream-side-unknown-code",
	})
	unknownReply := p.read("receipt")
	if unknownReply.Outcome != receipt.RetryQueued {
		t.Fatalf("unknown reason must stay retryable: %+v", unknownReply)
	}
	unknownRetry := p.read("data")
	if unknownRetry.Batch != unknownFrame.Batch {
		t.Fatalf("unknown-reason retry wrong: %+v", unknownRetry)
	}
	p.answer("ack", unknownRetry)

	// --- Every accepted permanent spelling settles immediately -------------
	aliases := []struct {
		stream string
		op     string
		hint   map[string]any
	}{
		{"alias-fatal", "nack", map[string]any{"reason": "fatal"}},
		{"alias-class", "nack", map[string]any{"class": "permanent"}},
		{"alias-kind", "nack", map[string]any{"kind": "permanent"}},
		{"alias-reason-token", "nack", map[string]any{"reason": "permanent_rejection"}},
		{"alias-bool", "nack", map[string]any{"permanent": true}},
		{"alias-fatal-bool", "nack", map[string]any{"fatal": true}},
		{"alias-reject-field", "nack", map[string]any{"reject": "permanent"}},
		{"alias-reject-op", "reject", map[string]any{}},
		{"alias-cjk", "nack", map[string]any{"reason": "永久拒收"}},
	}
	for _, tc := range aliases {
		p.pub(tc.stream, 1, tc.stream+"-payload")
		frame := p.read("data")
		message := map[string]any{"op": tc.op, "batch": frame.Batch, "last_seq": frame.Last}
		for key, value := range tc.hint {
			message[key] = value
		}
		p.send(message)
		reply := p.read("receipt")
		if reply.Outcome != receipt.Rejected || reply.State != receipt.Rejected || !reply.Permanent {
			t.Fatalf("%s/%s permanent spelling not settled: %+v", tc.stream, tc.op, reply)
		}
		// Each permanently rejected stream still accepts and delivers seq 2.
		p.pub(tc.stream, 2, tc.stream+"-next")
		next := p.read("data")
		if next.Stream != tc.stream || next.First != 2 || next.Batch == frame.Batch {
			t.Fatalf("%s continuation wrong: %+v", tc.stream, next)
		}
		if answer := p.answer("ack", next); answer.Outcome != receipt.Accepted {
			t.Fatalf("%s continuation ack: %+v", tc.stream, answer)
		}
	}

	// --- Aggregate observation surfaces ------------------------------------
	view := r.inspect(t, p.session)
	if view.Receipt.Counters.Rejected != uint64(len(aliases)+1) {
		t.Fatalf("receipt rejected counter = %d, want %d (view: %+v)",
			view.Receipt.Counters.Rejected, len(aliases)+1, view.Receipt.Counters)
	}
	if view.Receipt.Counters.ConfirmedRecords != 13 {
		t.Fatalf("confirmed records = %d, want 13", view.Receipt.Counters.ConfirmedRecords)
	}
	foundRejectedResult := false
	for _, result := range view.Receipt.Results {
		if result.Batch == first.Batch && result.State == receipt.Rejected {
			foundRejectedResult = true
		}
	}
	if !foundRejectedResult {
		t.Fatalf("runtime receipt results missing rejected batch %d: %+v", first.Batch, view.Receipt.Results)
	}

	report, found := r.samples.Report(r.clock.Now(), p.session, "ordered", false)
	if !found {
		t.Fatal("session sample report missing")
	}
	if report.Totals.RejectedBatches != uint64(len(aliases)+1) {
		t.Fatalf("sample rejected batches = %d, want %d", report.Totals.RejectedBatches, len(aliases)+1)
	}
	if report.Stream == nil || report.Stream.ConfirmedRecords != 1 {
		t.Fatalf("ordered stream confirmed records must be exactly 1 (seq 2): %+v", report.Stream)
	}

	timeline, ok := r.samples.Journal.BatchTimeline(p.session, first.Batch)
	if !ok || !timeline.FirstSendRetained || !timeline.TerminalRetained {
		t.Fatalf("batch timeline not retained: %+v ok=%v", timeline, ok)
	}
	sawRejectedReceiptEvent := false
	for _, event := range timeline.Events {
		if event.Kind == "receipt" && event.Reason == string(receipt.Rejected) {
			sawRejectedReceiptEvent = true
		}
	}
	if !sawRejectedReceiptEvent {
		t.Fatalf("timeline lacks terminal rejected receipt event: %+v", timeline.Events)
	}

	// The connection stays healthy and can drain cleanly.
	p.send(map[string]any{"op": "close"})
	p.read("draining")
	bye := p.read("bye")
	if bye.Code != "drained" {
		t.Fatalf("close did not drain: %+v", bye)
	}
}
