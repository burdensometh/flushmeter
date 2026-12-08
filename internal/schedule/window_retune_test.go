package schedule

import (
	"testing"
	"time"
)

func TestRebaseQuietWindowMovesAnchorToSwitch(t *testing.T) {
	first := time.Unix(100, 0)
	window := Open(first, 200*time.Millisecond, 600*time.Millisecond, false)
	window.Touch(first.Add(120 * time.Millisecond))
	if got := window.Deadline(); !got.Equal(first.Add(320 * time.Millisecond)) {
		t.Fatalf("original quiet deadline %v", got)
	}

	switchAt := first.Add(150 * time.Millisecond)
	window.Rebase(switchAt, 40*time.Millisecond, 300*time.Millisecond, false)
	if got := window.Deadline(); !got.Equal(switchAt.Add(40 * time.Millisecond)) {
		t.Fatalf("re-based quiet deadline %v, want %v", got, switchAt.Add(40*time.Millisecond))
	}
	if got := window.View().HardLimit; !got.Equal(first.Add(300 * time.Millisecond)) {
		t.Fatalf("hard limit must stay anchored at first accept: %v", got)
	}
}

func TestRebaseDeadlineWindowKeepsFirstAnchor(t *testing.T) {
	first := time.Unix(200, 0)
	window := Open(first, 200*time.Millisecond, 600*time.Millisecond, true)
	window.Touch(first.Add(120 * time.Millisecond))
	switchAt := first.Add(150 * time.Millisecond)
	window.Rebase(switchAt, 40*time.Millisecond, 300*time.Millisecond, true)
	// Fixed deadline mode ignores later touches: first + quiet.
	if got := window.Deadline(); !got.Equal(first.Add(40 * time.Millisecond)) {
		t.Fatalf("re-based fixed deadline %v, want %v", got, first.Add(40*time.Millisecond))
	}
}

func TestRebaseHardLimitCapsSoftDeadline(t *testing.T) {
	first := time.Unix(300, 0)
	window := Open(first, 200*time.Millisecond, 600*time.Millisecond, false)
	switchAt := first.Add(500 * time.Millisecond)
	window.Rebase(switchAt, 200*time.Millisecond, 250*time.Millisecond, false)
	// Quiet would land at switch+200, but the hard limit at first+250 wins.
	if got := window.Deadline(); !got.Equal(first.Add(250 * time.Millisecond)) {
		t.Fatalf("hard limit did not cap the soft deadline: %v", got)
	}
}

func TestRebaseDoesNotMoveLastBackwards(t *testing.T) {
	first := time.Unix(400, 0)
	window := Open(first, 200*time.Millisecond, 600*time.Millisecond, false)
	window.Touch(first.Add(90 * time.Millisecond))
	window.Rebase(first.Add(50*time.Millisecond), 30*time.Millisecond, 300*time.Millisecond, false)
	if got := window.Deadline(); !got.Equal(first.Add(120 * time.Millisecond)) {
		t.Fatalf("rebase moved the quiet anchor backwards: %v", got)
	}
}
