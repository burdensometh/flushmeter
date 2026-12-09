package transport_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"flushmeter/internal/policy"
	"flushmeter/internal/transport"
)

// fm09BacklogConfig keeps every stage stable under the manual clock: long
// aggregation windows, one-record batches for the send/receipt streams and
// long acknowledgement timeouts. Values stay within the policy bounds.
func fm09BacklogConfig() policy.Config {
	cfg := policy.DefaultConfig()
	cfg.Default.WindowMS = 10000
	cfg.Default.MaxAgeMS = 10000
	cfg.Default.BatchRecords = 64
	cfg.Default.BatchBytes = 256 * 1024
	cfg.Default.AckMS = 10000
	cfg.Default.MaxRetries = 0
	profile := func(records int) policy.Profile {
		return policy.Profile{
			Mode: policy.Window, WindowMS: 10000, MaxAgeMS: 10000,
			BatchRecords: records, BatchBytes: 256 * 1024, AckMS: 10000, MaxRetries: 0,
		}
	}
	cfg.Rules = []policy.Rule{
		{Prefix: "agg", Profile: profile(64)},
		{Prefix: "rcv", Profile: profile(1)},
		{Prefix: "blk", Profile: profile(1)},
	}
	return cfg
}

func fm09BacklogOptions() transport.Options {
	opts := transport.DefaultOptions()
	opts.Receipt.InFlight = 1
	return opts
}

func TestBacklogThreeStagesCountedOnce(t *testing.T) {
	r := start(t, fm09BacklogConfig(), fm09BacklogOptions())
	p := r.dial(t, "backlog")

	// Stage 1: two records stay inside the open aggregation batch.
	p.pub("agg-a", 1, "a1")
	p.pub("agg-a", 2, "a2")
	p.barrier("agg-settled")

	// Stage 3 first: one sealed one-record batch is fully sent and waits for
	// its receipt. The receipt credit is a single batch.
	p.pub("rcv-a", 1, "r1")
	sent := p.read("data")
	if sent.Stream != "rcv-a" || sent.Batch != 1 || sent.First != 1 || sent.Last != 1 {
		t.Fatalf("unexpected receipt-stage frame: %+v", sent)
	}

	// Stage 2: two more one-record batches seal behind the exhausted send
	// credit (in-flight slot occupied by rcv-a and blk-a is stream-head).
	p.pub("blk-a", 1, "b1")
	p.pub("blk-a", 2, "b2")
	p.barrier("blk-settled")

	r.clock.Advance(500 * time.Millisecond)

	// The TCP status command exposes the same consistent report.
	p.send(map[string]any{"op": "status", "stream": "blk-a"})
	statusMsg := p.read("status")
	if statusMsg.Progress == nil || statusMsg.Progress.Backlog == nil {
		t.Fatalf("status response missing backlog: %+v", statusMsg)
	}
	if sb := statusMsg.Progress.Backlog; sb.Stages.AwaitingSend.Records != 2 ||
		sb.Stages.Aggregating.Records != 2 || sb.Stages.AwaitingReceipt.Records != 1 {
		t.Fatalf("tcp status backlog mismatch: %+v", sb.Stages)
	}

	view := r.inspect(t, p.session)
	b := view.Backlog

	if b.Scope != "session" || b.Session != p.session {
		t.Fatalf("bad report scope: %+v", b)
	}
	agg := b.Stages.Aggregating
	if agg.Records != 2 || agg.Batches != 1 || agg.Bytes != 68 {
		t.Fatalf("aggregating stage: %+v", agg)
	}
	if agg.OldestStream != "agg-a" || agg.OldestSeq != 1 || agg.OldestWaitMS != 500 || agg.OldestAgeMS != 500 {
		t.Fatalf("aggregating oldest: %+v", agg)
	}
	if agg.OldestAt == nil || !agg.OldestAt.Equal(time.Unix(1234, 0)) {
		t.Fatalf("aggregating oldest timestamp: %v", agg.OldestAt)
	}

	send := b.Stages.AwaitingSend
	if send.Records != 2 || send.Batches != 2 || send.Bytes != 68 {
		t.Fatalf("awaiting-send stage: %+v", send)
	}
	if send.OldestBatch != 2 || send.OldestStream != "blk-a" || send.OldestSeq != 1 {
		t.Fatalf("awaiting-send oldest identity: %+v", send)
	}
	if send.OldestWaitMS != 500 || send.OldestAgeMS != 500 {
		t.Fatalf("awaiting-send wait/age: %+v", send)
	}
	if send.BlockedStreams != 1 || send.OldestSendable {
		t.Fatalf("send credit classification: blocked=%d sendable=%v", send.BlockedStreams, send.OldestSendable)
	}

	recv := b.Stages.AwaitingReceipt
	if recv.Records != 1 || recv.Batches != 1 || recv.Bytes != 34 {
		t.Fatalf("awaiting-receipt stage: %+v", recv)
	}
	if recv.OldestBatch != 1 || recv.OldestStream != "rcv-a" || recv.OldestSeq != 1 {
		t.Fatalf("awaiting-receipt oldest identity: %+v", recv)
	}
	if recv.OldestWaitMS != 500 || recv.OldestAgeMS != 500 {
		t.Fatalf("awaiting-receipt wait/age: %+v", recv)
	}

	if b.Totals.Records != 5 || b.Totals.Batches != 4 || b.Totals.Bytes != 170 {
		t.Fatalf("totals: %+v", b.Totals)
	}
	// The disjoint-stage invariant: queue counters cover open+ready, the
	// ledger counter covers sent-but-unacknowledged records, and every
	// accepted non-terminal record appears exactly once.
	if view.Queue.OpenRecords != 2 || view.Queue.ReadyRecords != 2 || view.Receipt.Records != 1 {
		t.Fatalf("source counters disagree: queue=%+v receipt=%+v", view.Queue, view.Receipt)
	}
	if b.Totals.Records != view.Queue.Records()+view.Receipt.Records {
		t.Fatalf("double counting: report=%d queue=%d receipt=%d", b.Totals.Records, view.Queue.Records(), view.Receipt.Records)
	}
	if b.Aggregating.Records != agg.Records || b.AwaitingSend.Records != send.Records || b.AwaitingReceipt.Records != recv.Records {
		t.Fatal("flat stage aliases diverge from nested stages")
	}
	if b.Open == nil || b.Open.Records != 2 || b.Ready == nil || b.Ready.Records != 2 ||
		b.Sealed == nil || b.Sealed.Records != 2 ||
		b.InFlight == nil || b.InFlight.Records != 1 || b.PendingAck == nil || b.PendingAck.Records != 1 ||
		b.PendingReceipt == nil || b.PendingReceipt.Records != 1 {
		t.Fatalf("vocabulary aliases missing: %+v", b)
	}

	streams := map[string]transport.StreamBacklog{}
	for _, row := range b.Streams {
		streams[row.Stream] = row
	}
	if row := streams["agg-a"]; row.AggregatingRecords != 2 || row.AggregatingBatches != 1 {
		t.Fatalf("agg stream row: %+v", row)
	}
	if row := streams["blk-a"]; row.AwaitingSendRecords != 2 || row.AwaitingSendBatches != 2 {
		t.Fatalf("blk stream row: %+v", row)
	}
	if row := streams["rcv-a"]; row.AwaitingReceiptRecords != 1 || row.AwaitingReceiptBatch != 1 {
		t.Fatalf("rcv stream row: %+v", row)
	}

	// Confirming the first complete frame removes its records from the
	// pending-send/receipt accounting and frees one credit slot: the oldest
	// blocked sealed frame is then fully written and moves to the receipt
	// stage.
	if answer := p.answer("ack", sent); answer.Outcome != "accepted" {
		t.Fatalf("ack rcv: %+v", answer)
	}
	moved := p.read("data")
	if moved.Batch != 2 || moved.Stream != "blk-a" || moved.Attempt != 1 || moved.First != 1 {
		t.Fatalf("expected credit-released blk frame 2: %+v", moved)
	}

	view = r.inspect(t, p.session)
	b = view.Backlog
	if b.Stages.AwaitingSend.Records != 1 || b.Stages.AwaitingSend.Batches != 1 ||
		b.Stages.AwaitingSend.OldestBatch != 3 || b.Stages.AwaitingSend.BlockedStreams != 1 {
		t.Fatalf("ready after credit release: %+v", b.Stages.AwaitingSend)
	}
	next := b.Stages.AwaitingReceipt
	if next.Records != 1 || next.OldestBatch != 2 || next.OldestStream != "blk-a" {
		t.Fatalf("receipt after move: %+v", next)
	}
	// The manual clock has not advanced since the frame was written, so the
	// in-stage wait is zero while the record's end-to-end age stays 500 ms.
	if next.OldestWaitMS != 0 || next.OldestAgeMS != 500 {
		t.Fatalf("receipt timing after move: wait=%d age=%d", next.OldestWaitMS, next.OldestAgeMS)
	}
	if b.Stages.Aggregating.Records != 2 || b.Totals.Records != 4 {
		t.Fatalf("invariant after move: stages=%+v totals=%+v", b.Stages, b.Totals)
	}

	// Drain the moved batch and the remaining sealed suffix; the receipt and
	// send stages empty while the never-flushed aggregation batch remains.
	if answer := p.answer("ack", moved); answer.Outcome != "accepted" {
		t.Fatalf("ack moved: %+v", answer)
	}
	last := p.read("data")
	if last.Batch != 3 || last.First != 2 || last.Last != 2 {
		t.Fatalf("expected blk suffix batch 3: %+v", last)
	}
	if answer := p.answer("ack", last); answer.Outcome != "accepted" {
		t.Fatalf("ack last: %+v", answer)
	}
	view = r.inspect(t, p.session)
	b = view.Backlog
	if b.Stages.AwaitingSend.Records != 0 || b.Stages.AwaitingReceipt.Records != 0 {
		t.Fatalf("send/receipt stages should be empty: %+v", b.Stages)
	}
	if b.Stages.Aggregating.Records != 2 {
		t.Fatalf("aggregation batch must remain until sealed: %+v", b.Stages.Aggregating)
	}
}

func TestBacklogGlobalAndHTTPEndpoint(t *testing.T) {
	r := start(t, fm09BacklogConfig(), transport.DefaultOptions())
	p1 := r.dial(t, "global-one")
	p2 := r.dial(t, "global-two")
	p1.pub("agg-one", 1, "x")
	p1.barrier("one")
	p2.pub("agg-two", 1, "y")
	p2.pub("agg-two", 2, "z")
	p2.barrier("two")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	single, err := r.server.Backlog(ctx, p1.session, true)
	if err != nil {
		t.Fatal(err)
	}
	if single.Scope != "session" || single.Session != p1.session || single.Stages.Aggregating.Records != 1 {
		t.Fatalf("single backlog: %+v", single)
	}

	global, err := r.server.BacklogAll(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if global.Scope != "global" || len(global.Sessions) != 2 {
		t.Fatalf("global report: scope=%s sessions=%d", global.Scope, len(global.Sessions))
	}
	if global.Stages.Aggregating.Records != 3 || global.Aggregating.Records != 3 || global.Totals.Records != 3 {
		t.Fatalf("global aggregation totals: %+v", global.Stages.Aggregating)
	}
	if global.Sessions[0].Session != p1.session || global.Sessions[1].Session != p2.session {
		t.Fatalf("sessions must be ordered by id: %d %d", global.Sessions[0].Session, global.Sessions[1].Session)
	}
	if len(global.Sessions[1].Streams) != 1 || global.Sessions[1].Streams[0].AggregatingRecords != 2 {
		t.Fatalf("detail streams in session report: %+v", global.Sessions[1].Streams)
	}

	mux := http.NewServeMux()
	r.server.RegisterHTTP(mux)

	getJSON := func(target string, status int) map[string]any {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, target, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s: status %d want %d body=%s", target, rec.Code, status, rec.Body.String())
		}
		var decoded map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("%s: invalid JSON: %v body=%s", target, err, rec.Body.String())
		}
		return decoded
	}

	// Canonical per-session route with the session= query parameter.
	one := getJSON("/runtime/backlog?session="+strconv.FormatUint(p1.session, 10)+"&detail=1", http.StatusOK)
	if one["scope"] != "session" || one["session"] != float64(p1.session) {
		t.Fatalf("per-session HTTP envelope: %+v", one)
	}
	stages, ok := one["stages"].(map[string]any)
	if !ok {
		t.Fatalf("missing nested stages: %v", one)
	}
	agg, ok := stages["aggregating"].(map[string]any)
	if !ok || agg["records"] != float64(1) {
		t.Fatalf("nested aggregating stage: %+v", stages)
	}
	// Flat and vocabulary aliases must carry the same measurement.
	if flat, ok := one["aggregating"].(map[string]any); !ok || flat["records"] != float64(1) {
		t.Fatalf("flat aggregating alias missing: %v", one["aggregating"])
	}
	if open, ok := one["open"].(map[string]any); !ok || open["records"] != float64(1) {
		t.Fatalf("open alias missing: %v", one["open"])
	}
	if _, ok := agg["oldest_wait_ms"]; !ok {
		t.Fatalf("oldest_wait_ms absent: %+v", agg)
	}

	// Global route without a session id.
	all := getJSON("/runtime/backlog", http.StatusOK)
	if all["scope"] != "global" {
		t.Fatalf("global scope: %v", all["scope"])
	}
	if sessions, ok := all["sessions"].([]any); !ok || len(sessions) != 2 {
		t.Fatalf("global sessions: %v", all["sessions"])
	}
	if totals, ok := all["totals"].(map[string]any); !ok || totals["records"] != float64(3) {
		t.Fatalf("global totals: %+v", all["totals"])
	}

	// Route/parameter compatibility aliases.
	alias := getJSON("/runtime/queues?id="+strconv.FormatUint(p2.session, 10), http.StatusOK)
	if alias["session"] != float64(p2.session) || alias["scope"] != "session" {
		t.Fatalf("alias route /runtime/queues?id=: %+v", alias)
	}
	getJSON("/runtime/backlog?session=999999", http.StatusNotFound)
	getJSON("/runtime/backlog?session=0", http.StatusBadRequest)
	getJSON("/runtime/backlog?session=bad", http.StatusBadRequest)
	getJSON("/runtime/backlog", http.StatusOK)
}
