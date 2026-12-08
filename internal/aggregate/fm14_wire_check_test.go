package aggregate

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"flushmeter/internal/policy"
)

func fm14TestSelection(budget int) policy.Selection {
	profile := policy.Profile{
		Mode: policy.Deadline, WindowMS: 10000, MaxAgeMS: 10000,
		BatchRecords: 64, BatchBytes: budget, AckMS: 1500, MaxRetries: 2,
	}
	return policy.Selection{Generation: 1, Profile: profile}
}

func fm14EscapingPayload(i int) string {
	return strings.Repeat("a\"\\\n\t", 6) + fmt.Sprintf("-%02d", i)
}

// TestFM14OversizeSingleRecordRejectedWithoutConsumingSequence exercises the
// aggregate admission gate directly: a record whose lone wire frame exceeds
// the budget is rejected with CodeFrameLimit and the same sequence can then
// be accepted with a compliant payload.
func TestFM14OversizeSingleRecordRejectedWithoutConsumingSequence(t *testing.T) {
	a := New(DefaultLimits())
	sel := fm14TestSelection(256)
	now := time.Unix(1700000000, 0)

	oversize := strings.Repeat(`"`, 300)
	if _, err := a.Accept(now, "unit", 1, oversize, sel); err == nil {
		t.Fatal("expected frame_limit rejection for an oversize single record")
	} else {
		var input *InputError
		if !errors.As(err, &input) || input.Code != CodeFrameLimit || input.Expected != 1 {
			t.Fatalf("unexpected rejection: %v", err)
		}
	}

	change, err := a.Accept(now.Add(time.Millisecond), "unit", 1, "ok", sel)
	if err != nil {
		t.Fatalf("same sequence must be accepted after rejection: %v", err)
	}
	if !change.Accepted || a.Streams()[0].LastAccepted != 1 {
		t.Fatalf("sequence was not accepted cleanly: %+v", change)
	}
}

// TestFM14WirePackingSplitsAndBoundsFrames verifies the greedy wire-accurate
// packing at the accumulator level: every sealed frame's exact encoded line
// stays within the budget and the split pieces cover the sequence in order.
func TestFM14WirePackingSplitsAndBoundsFrames(t *testing.T) {
	const budget = 256
	const n = 13
	a := New(DefaultLimits())
	sel := fm14TestSelection(budget)
	now := time.Unix(1700000000, 0)

	// seq 1 is the small retry after the rejection path (covered above); here
	// start with a small record then an escape-heavy burst.
	if _, err := a.Accept(now, "burst", 1, "start", sel); err != nil {
		t.Fatal(err)
	}
	for i := 2; i <= n; i++ {
		if _, err := a.Accept(now.Add(time.Duration(i)*time.Millisecond), "burst", uint64(i), fm14EscapingPayload(i), sel); err != nil {
			t.Fatalf("accept seq %d: %v", i, err)
		}
	}
	if change := a.Flush(now.Add(time.Second), "burst", CauseManual); change.SealedBatches < 1 {
		t.Fatalf("flush sealed no batches: %+v", change)
	}

	var frames []Frame
	for {
		frame, ok := a.Take(func(Frame) bool { return true })
		if !ok {
			break
		}
		frames = append(frames, frame)
	}
	if len(frames) < 2 {
		t.Fatalf("expected wire splitting, got %d frames", len(frames))
	}

	next := uint64(1)
	for index, frame := range frames {
		// Exact first-send wire length with the real sealed cause.
		if size := wireSizeJSON(frame, 1); size > budget {
			t.Fatalf("frame %d batch=%d exact wire %d > budget %d", index, frame.ID, size, budget)
		}
		// Conservative upper bound used by the packer (longest cause and the
		// largest retry attempt the profile allows).
		boundFrame := frame
		boundFrame.Cause = CauseDeadline
		if size := wireSizeJSON(boundFrame, frame.Selection.Profile.MaxRetries+1); size > budget {
			t.Fatalf("frame %d batch=%d upper bound %d > budget %d", index, frame.ID, size, budget)
		}
		if frame.First() != next {
			t.Fatalf("frame %d starts at %d, expected %d", index, frame.First(), next)
		}
		for _, rec := range frame.Records {
			if rec.Sequence != next {
				t.Fatalf("sequence gap: got %d want %d", rec.Sequence, next)
			}
			next++
		}
	}
	if next != n+1 {
		t.Fatalf("covered through seq %d, want %d", next-1, n)
	}
}
