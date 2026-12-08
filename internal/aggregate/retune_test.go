package aggregate

import (
	"testing"
	"time"

	"flushmeter/internal/policy"
)

func testSelection(gen uint64, mode policy.Mode, windowMS, maxAgeMS, records int) policy.Selection {
	profile := policy.Profile{
		Mode: mode, WindowMS: windowMS, MaxAgeMS: maxAgeMS,
		BatchRecords: records, BatchBytes: 32768, AckMS: 500, MaxRetries: 2,
	}
	return policy.Selection{Generation: gen, Profile: profile}
}

func TestRetuneShortensWindowModeInPlace(t *testing.T) {
	now := time.Unix(1000, 0)
	acc := New(DefaultLimits())
	old := testSelection(1, policy.Window, 200, 600, 16)
	if _, err := acc.Accept(now, "quiet", 1, "a", old); err != nil {
		t.Fatal(err)
	}
	// A second record inside the open window extends the quiet anchor but
	// neither the 200 ms deadline nor the 600 ms hard limit seals it.
	if _, err := acc.Accept(now.Add(100*time.Millisecond), "quiet", 2, "b", old); err != nil {
		t.Fatal(err)
	}
	if acc.Counts().OpenRecords != 2 {
		t.Fatalf("setup should keep one open batch: %+v", acc.Counts())
	}

	switchAt := now.Add(120 * time.Millisecond)
	// Keep the hard limit beyond the soft deadline so quiet timing decides.
	next := testSelection(2, policy.Window, 40, 200, 16)
	changes := acc.RetuneAll(switchAt, func(string) policy.Selection { return next })
	if len(changes) != 1 || changes[0].Stream != "quiet" {
		t.Fatalf("unexpected changes: %+v", changes)
	}
	// Window mode anchors quiet time at the most recent activity; Rebase
	// moves the anchor forward to the switch instant, so the deadline is
	// switch + 40 ms, still inside the re-based hard limit (first + 200 ms).
	wantDeadline := switchAt.Add(40 * time.Millisecond)
	if !changes[0].Deadline.Equal(wantDeadline) {
		t.Fatalf("deadline %v, want %v", changes[0].Deadline, wantDeadline)
	}
	if changes[0].SealedBatches != 0 {
		t.Fatal("retune must not seal batches")
	}
	// Still open and merges new records under the new rule.
	if _, err := acc.Accept(now.Add(130*time.Millisecond), "quiet", 3, "c", next); err != nil {
		t.Fatal(err)
	}
	if acc.Counts().OpenRecords != 3 {
		t.Fatalf("records did not merge: %+v", acc.Counts())
	}
	// The third record re-touches the quiet anchor to now+130, so the
	// deadline follows to +170; expiring just past it seals all three.
	change := acc.Expire(now.Add(171*time.Millisecond), "quiet")
	if change.SealedBatches != 1 || change.SealedRecords != 3 {
		t.Fatalf("expected one sealed batch of three: %+v", change)
	}
}

func TestRetuneDeadlineModeAnchorsAtFirstRecord(t *testing.T) {
	now := time.Unix(2000, 0)
	acc := New(DefaultLimits())
	old := testSelection(1, policy.Deadline, 200, 600, 16)
	if _, err := acc.Accept(now, "quiet", 1, "a", old); err != nil {
		t.Fatal(err)
	}
	if _, err := acc.Accept(now.Add(100*time.Millisecond), "quiet", 2, "b", old); err != nil {
		t.Fatal(err)
	}

	next := testSelection(2, policy.Deadline, 40, 300, 16)
	changes := acc.RetuneAll(now.Add(100*time.Millisecond), func(string) policy.Selection { return next })
	// Deadline mode measures from the first accepted record regardless of
	// later touches, and is capped by the original hard limit (first+300).
	wantDeadline := now.Add(40 * time.Millisecond)
	if !changes[0].Deadline.Equal(wantDeadline) {
		t.Fatalf("deadline %v, want %v", changes[0].Deadline, wantDeadline)
	}
}

func TestRetuneImmediateExpiryAndHardLimit(t *testing.T) {
	now := time.Unix(3000, 0)
	acc := New(DefaultLimits())
	old := testSelection(1, policy.Window, 200, 600, 16)
	if _, err := acc.Accept(now, "quiet", 1, "a", old); err != nil {
		t.Fatal(err)
	}
	switchAt := now.Add(170 * time.Millisecond)
	next := testSelection(2, policy.Window, 25, 80, 16)
	changes := acc.RetuneAll(switchAt, func(string) policy.Selection { return next })
	if len(changes) != 1 || changes[0].Deadline.IsZero() {
		t.Fatalf("expected a concrete deadline: %+v", changes)
	}
	if changes[0].Deadline.After(switchAt) {
		t.Fatalf("overdue window should report an expired deadline: %v", changes[0].Deadline)
	}
	change := acc.Expire(switchAt, "quiet")
	if change.SealedBatches != 1 || change.SealedRecords != 1 {
		t.Fatalf("expired retune did not seal: %+v", change)
	}
}

func TestRetuneResolvesPerStreamAndSkipsUnchanged(t *testing.T) {
	now := time.Unix(4000, 0)
	acc := New(DefaultLimits())
	old := testSelection(1, policy.Window, 200, 600, 16)
	if _, err := acc.Accept(now, "quiet.alpha", 1, "a", old); err != nil {
		t.Fatal(err)
	}
	if _, err := acc.Accept(now, "bulk.beta", 1, "c", old); err != nil {
		t.Fatal(err)
	}
	prefix := testSelection(2, policy.Window, 30, 120, 8)
	prefix.Prefix = "bulk."
	resolve := func(stream string) policy.Selection {
		if len(stream) >= 5 && stream[:5] == "bulk." {
			return prefix
		}
		return old
	}
	changes := acc.RetuneAll(now.Add(10*time.Millisecond), resolve)
	if len(changes) != 2 {
		t.Fatalf("expected one mutation per open stream: %+v", changes)
	}
	deadlines := map[string]time.Time{}
	for _, change := range changes {
		deadlines[change.Stream] = change.Deadline
	}
	if !deadlines["bulk.beta"].Equal(now.Add(40 * time.Millisecond)) {
		t.Fatalf("prefix stream not re-based to the 30 ms window: %v", deadlines["bulk.beta"])
	}
	if !deadlines["quiet.alpha"].Equal(now.Add(200 * time.Millisecond)) {
		t.Fatalf("unmatched stream should keep its 200 ms window: %v", deadlines["quiet.alpha"])
	}
}

func TestRetuneIgnoresSealedBatchesAndEmptyStreams(t *testing.T) {
	now := time.Unix(5000, 0)
	acc := New(DefaultLimits())
	old := testSelection(1, policy.Window, 200, 600, 2)
	if _, err := acc.Accept(now, "quiet", 1, "a", old); err != nil {
		t.Fatal(err)
	}
	frame, err := acc.Accept(now, "quiet", 2, "b", old)
	if err != nil || frame.SealedBatches != 1 {
		t.Fatalf("size seal: %+v %v", frame, err)
	}
	next := testSelection(2, policy.Window, 25, 80, 2)
	if changes := acc.RetuneAll(now.Add(50*time.Millisecond), func(string) policy.Selection { return next }); len(changes) != 0 {
		t.Fatalf("sealed/ready batches must not be re-tuned: %+v", changes)
	}
	ready, ok := acc.Take(func(Frame) bool { return true })
	if !ok || ready.ID == 0 || ready.Selection.Generation != 1 {
		t.Fatalf("sealed frame must retain its captured generation: %+v", ready)
	}
}
