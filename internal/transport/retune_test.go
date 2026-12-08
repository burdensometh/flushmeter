package transport_test

import (
	"testing"
	"time"

	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
	"flushmeter/internal/transport"
)

// TestOnlineRetuneShortensOpenBatch verifies that a policy update observed
// on the same connection re-bases an already open batch onto the shorter
// window instead of making it wait out the old one, while records arriving
// before the new deadline still merge into the same batch.
func TestOnlineRetuneShortensOpenBatch(t *testing.T) {
	cfg := policy.DefaultConfig()
	cfg.Default.WindowMS = 200
	cfg.Default.MaxAgeMS = 600
	cfg.Default.BatchRecords = 16
	r := start(t, cfg, transport.DefaultOptions())
	p := r.dial(t, "retune")

	p.pub("quiet", 1, "one")
	p.barrier("first")
	origin := r.clock.Now()
	view := r.inspect(t, p.session)
	if view.Queue.OpenRecords != 1 || view.Deadlines.Next == nil ||
		!view.Deadlines.Next.At.Equal(origin.Add(200*time.Millisecond)) {
		t.Fatalf("unexpected initial deadline: %+v", view)
	}

	// The batch stays open past half of the old window with no output.
	r.clock.Advance(100 * time.Millisecond)
	p.pub("quiet", 2, "two")
	p.barrier("second")
	if r.inspect(t, p.session).Queue.OpenRecords != 2 {
		t.Fatal("open batch sealed under the old window before the switch")
	}

	cfg.Default.WindowMS = 40
	cfg.Default.MaxAgeMS = 120
	if current, changed, err := r.store.Update(1, cfg); err != nil || !changed || current.Generation != 2 {
		t.Fatalf("policy update: %v %v %v", current, changed, err)
	}
	// A command on the same connection is the observation boundary.
	pong := p.barrier("switch")
	if pong.Generation != 2 {
		t.Fatalf("generation not observed: %+v", pong)
	}

	after := r.inspect(t, p.session)
	// In window mode the re-based deadline is last-touch + 40 ms, capped by
	// the hard limit (first + 120 ms). It must be strictly earlier than the
	// original 200 ms deadline still pending before the switch.
	if after.Queue.OpenRecords != 2 || after.Deadlines.Next == nil {
		t.Fatalf("missing re-based deadline: %+v", after)
	}
	next := after.Deadlines.Next.At
	// Window mode anchors quiet time at the last accepted record; the
	// deadline may land anywhere from the switch instant up to +40 ms, but
	// must be strictly earlier than the original 200 ms deadline.
	lowerBound := origin.Add(100 * time.Millisecond)
	upperBound := origin.Add(200 * time.Millisecond)
	if next.Before(lowerBound) || !next.Before(upperBound) {
		t.Fatalf("re-based deadline %v not within [%v %v)", next, lowerBound, upperBound)
	}

	// A third record before the new deadline must merge, not start a batch.
	p.pub("quiet", 3, "three")
	p.barrier("merge")
	if got := r.inspect(t, p.session).Queue.OpenRecords; got != 3 {
		t.Fatalf("new record did not merge into the re-based batch: %d", got)
	}

	r.clock.Advance(40 * time.Millisecond)
	frame := p.read("data")
	if frame.Generation != 2 || frame.First != 1 || frame.Last != 3 || len(frame.Records) != 3 {
		t.Fatalf("re-based batch lost ordering or identity: %+v", frame)
	}
	if frame.Cause != "deadline" {
		t.Fatalf("expected deadline seal, got %q", frame.Cause)
	}
	if answer := p.answer("ack", frame); answer.Outcome != receipt.Accepted {
		t.Fatalf("confirmation: %+v", answer)
	}
}

// TestOnlineRetuneExpiresImmediately ensures an already-overdue open batch
// is sealed on the short schedule's first pump without losing records or
// disturbing the connection.
func TestOnlineRetuneExpiresImmediately(t *testing.T) {
	cfg := policy.DefaultConfig()
	cfg.Default.WindowMS = 200
	cfg.Default.MaxAgeMS = 600
	r := start(t, cfg, transport.DefaultOptions())
	p := r.dial(t, "overdue")

	p.pub("quiet", 1, "old")
	p.barrier("first")
	r.clock.Advance(150 * time.Millisecond)
	p.pub("quiet", 2, "older")
	p.barrier("second")

	cfg.Default.WindowMS = 25
	cfg.Default.MaxAgeMS = 80
	if _, changed, err := r.store.Update(1, cfg); err != nil || !changed {
		t.Fatalf("policy update: %v %v", changed, err)
	}
	// The 170 ms-old batch is past both the 25 ms window and 80 ms age
	// limit, so observing the policy seals and sends it ahead of the pong.
	frame := p.read("data")
	if frame.Generation != 2 || frame.First != 1 || frame.Last != 2 || len(frame.Records) != 2 {
		t.Fatalf("overdue batch contents changed: %+v", frame)
	}
	if answer := p.answer("ack", frame); answer.Outcome != receipt.Accepted {
		t.Fatalf("confirmation: %+v", answer)
	}
	if pong := p.barrier("drained-ping"); pong.Generation != 2 {
		t.Fatalf("generation after drain: %+v", pong)
	}
	runtime := r.inspect(t, p.session)
	if runtime.Queue.Records() != 0 || runtime.Receipt.Active != 0 {
		t.Fatalf("state after immediate expiry: %+v", runtime)
	}
}

// TestOnlineRetuneKeepsSealedAndInFlightIdentity checks that ready and
// in-flight batches keep the rule and identity captured before the switch,
// while new batches use the new profile, and per-stream ordering survives.
func TestOnlineRetuneKeepsSealedAndInFlightIdentity(t *testing.T) {
	cfg := policy.DefaultConfig()
	cfg.Default.WindowMS = 200
	cfg.Default.MaxAgeMS = 600
	cfg.Default.BatchRecords = 2
	r := start(t, cfg, transport.DefaultOptions())
	p := r.dial(t, "identity")

	p.pub("quiet", 1, "a")
	p.pub("quiet", 2, "b")
	first := p.read("data") // full at two records, generation 1, unacked
	if first.Generation != 1 || first.Batch == 0 {
		t.Fatalf("unexpected first batch: %+v", first)
	}

	// Another stream opens a batch before the switch so both states coexist.
	p.pub("other", 1, "c")
	p.barrier("open-next")
	cfg.Default.WindowMS = 30
	cfg.Default.MaxAgeMS = 90
	cfg.Default.BatchRecords = 4
	if _, changed, err := r.store.Update(1, cfg); err != nil || !changed {
		t.Fatalf("policy update: %v %v", changed, err)
	}
	p.barrier("switch")

	p.pub("other", 2, "d")
	p.barrier("second-record")
	r.clock.Advance(40 * time.Millisecond)
	second := p.read("data")
	if second.Batch == first.Batch {
		t.Fatal("new batch reused the in-flight batch identity")
	}
	if second.Generation != 2 || second.Stream != "other" || second.First != 1 || second.Last != 2 {
		t.Fatalf("new batch did not use the post-switch rule: %+v", second)
	}

	// In-flight first batch still answers on its original identity.
	if answer := p.answer("ack", first); answer.Outcome != receipt.Accepted || answer.Batch != first.Batch {
		t.Fatalf("original batch receipt changed: %+v", answer)
	}
	if answer := p.answer("ack", second); answer.Outcome != receipt.Accepted {
		t.Fatalf("second batch receipt: %+v", answer)
	}
	if answer := p.answer("ack", first); answer.Outcome != receipt.Duplicate {
		t.Fatalf("duplicate handling lost after switch: %+v", answer)
	}
	p.barrier("still-connected")
}
