package receipt

import (
	"testing"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
)

func fm20Frame(id uint64, stream string, seqs ...uint64) aggregate.Frame {
	records := make([]aggregate.Record, 0, len(seqs))
	for _, seq := range seqs {
		records = append(records, aggregate.Record{Sequence: seq, Payload: "payload", Accepted: time.Unix(100, 0)})
	}
	profile := policy.DefaultConfig().Default
	return aggregate.Frame{
		ID: id, Stream: stream, Records: records,
		Selection: policy.Selection{Generation: 1, Profile: profile},
		Bytes:     32 * len(records),
	}
}

func fm20StartedLedger(t *testing.T) (*Ledger, time.Time) {
	t.Helper()
	l := New(DefaultLimits())
	now := time.Unix(1000, 0)
	frame := fm20Frame(1, "ordered", 1)
	if err := l.Begin(frame); err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := l.WriteComplete(1, now); err != nil {
		t.Fatalf("write complete: %v", err)
	}
	return l, now
}

func TestFM20ClassifyRejectionVocabulary(t *testing.T) {
	permanent := []string{"permanent", "PERMANENT", " permanent ", "permanent_rejection", "fatal", "terminal", "hard_reject", "rejected", "cannot_process", "永久拒收", "downstream-permanent-failure"}
	for _, token := range permanent {
		if got := ClassifyRejection(token); got != ClassPermanent {
			t.Errorf("token %q classified as %q, want permanent", token, got)
		}
	}
	temporary := []string{"", "temporary", "temp", "busy", "backlog", "transient", "retry_later", "rate_limited", "timeout", "未知原因", "临时拒收"}
	for _, token := range temporary {
		if got := ClassifyRejection(token); got != ClassTemporary {
			t.Errorf("token %q classified as %q, want temporary", token, got)
		}
	}
}

func TestFM20PermanentRejectSettlesAndRetains(t *testing.T) {
	l, now := fm20StartedLedger(t)

	reply := l.Reject(1, 1, now, "permanent")
	if reply.Outcome != Rejected {
		t.Fatalf("outcome = %q, want rejected", reply.Outcome)
	}
	if reply.Final == nil || reply.Final.State != Rejected {
		t.Fatalf("final result: %+v", reply.Final)
	}
	if reply.Final.RejectionClass != ClassPermanent || reply.Final.Reason != "permanent" {
		t.Fatalf("rejection evidence not retained: %+v", reply.Final)
	}
	if l.View(false).Active != 0 {
		t.Fatal("rejected batch still active")
	}
	if l.counts.Rejected != 1 || l.counts.ConfirmedRecords != 0 || l.counts.ConfirmedBatches != 0 {
		t.Fatalf("counters: %+v", l.counts)
	}
	look := l.Find(1)
	if !look.Known || look.Terminal == nil || look.Terminal.State != Rejected {
		t.Fatalf("queryable result missing: %+v", look)
	}
	// The stream slot is freed so its ordered suffix can start.
	next := fm20Frame(2, "ordered", 2)
	if !l.CanStart(next) {
		t.Fatal("same stream blocked after permanent rejection")
	}
	if err := l.Begin(next); err != nil {
		t.Fatalf("suffix begin: %v", err)
	}
}

func TestFM20LateReceiptsDoNotFlipPermanentRejection(t *testing.T) {
	l, now := fm20StartedLedger(t)
	if reply := l.Reject(1, 1, now, "permanent"); reply.Final == nil {
		t.Fatal("initial reject did not settle")
	}

	// A late success ack must report the retained rejection, never confirm.
	lateAck := l.Ack(1, 1, now.Add(time.Second))
	if lateAck.Outcome != Terminal || lateAck.Final == nil || lateAck.Final.State != Rejected {
		t.Fatalf("late ack changed verdict: %+v", lateAck)
	}
	// A duplicate permanent nack is idempotent against the settled result.
	dupNack := l.Nack(1, 1, now.Add(time.Second), "permanent")
	if dupNack.Outcome != Terminal || dupNack.Final == nil || dupNack.Final.State != Rejected {
		t.Fatalf("duplicate nack changed verdict: %+v", dupNack)
	}
	// A mismatched position is rejected without touching the result.
	bad := l.Ack(1, 99, now)
	if bad.Outcome != BadPosition {
		t.Fatalf("bad position: %+v", bad)
	}
	if l.Find(1).Terminal.State != Rejected {
		t.Fatal("stored rejection mutated")
	}
	if l.counts.ConfirmedRecords != 0 {
		t.Fatal("permanently rejected records counted as confirmed")
	}
}

func TestFM20LegacyAndTemporaryNackStillRetry(t *testing.T) {
	// Legacy reason-less nack keeps the old retry semantics.
	l, now := fm20StartedLedger(t)
	legacy := l.Nack(1, 1, now)
	if legacy.Outcome != RetryQueued || legacy.RetryAt.IsZero() {
		t.Fatalf("legacy nack: %+v", legacy)
	}
	attempt, _, ok := l.ReadyRetry(1, now)
	if !ok || attempt.Number != 2 {
		t.Fatalf("expected retry attempt 2: %+v ok=%v", attempt, ok)
	}
	if _, err := l.WriteComplete(1, now); err != nil {
		t.Fatal(err)
	}
	if ack := l.Ack(1, 1, now); ack.Outcome != Accepted || ack.Final.State != Confirmed {
		t.Fatalf("retry then ack: %+v", ack)
	}

	// Explicit temporary reason behaves like the legacy path.
	l2, now2 := fm20StartedLedger(t)
	temp := l2.NackWithReason(1, 1, "temporary", now2)
	if temp.Outcome != RetryQueued {
		t.Fatalf("temporary nack: %+v", temp)
	}
	if _, _, ok := l2.ReadyRetry(1, now2); !ok {
		t.Fatal("temporary rejection was not retried")
	}

	// Unknown reason tokens stay retryable (safe compatibility default).
	l3, now3 := fm20StartedLedger(t)
	unknown := l3.NackWithReason(1, 1, "some-new-downstream-code", now3)
	if unknown.Outcome != RetryQueued {
		t.Fatalf("unknown reason should retry: %+v", unknown)
	}
}

func TestFM20PermanentRejectWithWrongPositionIsBadPosition(t *testing.T) {
	l, now := fm20StartedLedger(t)
	bad := l.Reject(1, 2, now, "permanent")
	if bad.Outcome != BadPosition {
		t.Fatalf("expected bad_position, got %+v", bad)
	}
	if l.View(false).Active != 1 {
		t.Fatal("failed position check settled the batch")
	}
	if l.Find(1).Terminal != nil {
		t.Fatal("no terminal result should exist")
	}
}

func TestFM20TemporaryThenPermanentUpgradesSettlement(t *testing.T) {
	l, now := fm20StartedLedger(t)
	temp := l.Nack(1, 1, now, "temporary")
	if temp.Outcome != RetryQueued {
		t.Fatalf("temporary nack: %+v", temp)
	}
	// A later permanent verdict wins over the pending retry and settles now.
	perm := l.Reject(1, 1, now.Add(time.Millisecond), "permanent")
	if perm.Outcome != Rejected || perm.Final == nil || perm.Final.State != Rejected {
		t.Fatalf("upgrade reject: %+v", perm)
	}
	if l.View(false).Active != 0 || l.Find(1).Terminal == nil {
		t.Fatal("batch should be settled and queryable")
	}
	if _, _, ok := l.ReadyRetry(1, now.Add(time.Second)); ok {
		t.Fatal("settled batch must not be retryable")
	}
}
