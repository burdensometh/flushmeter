package transport

import (
	"errors"
	"testing"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
	"flushmeter/internal/schedule"
)

// newPausedHeldSession builds the minimal session state resumeStream touches:
// one in-flight delivery on a paused stream whose retry has been parked.
func newPausedHeldSession(t *testing.T, capacity int) *session {
	t.Helper()
	ledger := receipt.New(receipt.Limits{InFlight: 4, Bytes: 1 << 20, History: 8})
	frame := aggregate.Frame{
		ID: 10, Stream: "held", Bytes: 64,
		Selection: policy.Selection{Generation: 1},
		Records:   []aggregate.Record{{Sequence: 1, Payload: "x"}},
	}
	if err := ledger.Begin(frame); err != nil {
		t.Fatalf("begin held delivery: %v", err)
	}
	return &session{
		ledger:      ledger,
		deadlines:   schedule.NewQueue(capacity),
		paused:      map[string]struct{}{"held": {}},
		heldRetries: map[uint64]struct{}{10: {}},
	}
}

func TestResumeRollsBackWhenDeadlineReArmFails(t *testing.T) {
	s := newPausedHeldSession(t, 1)
	// Occupy the only deadline slot so the parked retry cannot be re-armed.
	if err := s.deadlines.Arm(schedule.FlushKey("other"), time.Now()); err != nil {
		t.Fatal(err)
	}

	changed, err := s.resumeStream("held", time.Now())
	if !changed || !errors.Is(err, schedule.ErrCapacity) {
		t.Fatalf("expected capacity error, got changed=%v err=%v", changed, err)
	}
	if !s.isPaused("held") {
		t.Fatal("stream was un-paused despite the failed resume")
	}
	if _, held := s.heldRetries[10]; !held {
		t.Fatal("parked retry was dropped on the failed resume")
	}
	if view := s.deadlines.View(false); view.Pending != 1 {
		t.Fatalf("rollback disturbed the unrelated deadline: %+v", view)
	}

	// Once capacity frees up, retrying the resume succeeds and self-heals.
	s.deadlines.Cancel(schedule.FlushKey("other"))
	changed, err = s.resumeStream("held", time.Now())
	if !changed || err != nil {
		t.Fatalf("retry resume: changed=%v err=%v", changed, err)
	}
	if s.isPaused("held") || len(s.heldRetries) != 0 {
		t.Fatal("resume did not clear the pause and held state")
	}
	view := s.deadlines.View(false)
	if view.Pending != 1 || view.Next == nil || view.Next.Kind != "retry" || view.Next.Batch != 10 {
		t.Fatalf("parked retry was not re-armed: %+v", view)
	}
}

func TestResumeUnknownStreamIsNoOp(t *testing.T) {
	s := newPausedHeldSession(t, 4)
	changed, err := s.resumeStream("never-paused", time.Now())
	if changed || err != nil {
		t.Fatalf("resume of an unknown stream must be a no-op: %v %v", changed, err)
	}
	if !s.isPaused("held") || len(s.heldRetries) != 1 {
		t.Fatal("no-op resume mutated session state")
	}
}
