package schedule

import "time"

type Window struct {
	quiet  time.Duration
	maxAge time.Duration
	fixed  bool
	first  time.Time
	last   time.Time
	limit  time.Time
}

func Open(now time.Time, quiet, maxAge time.Duration, fixed bool) Window {
	return Window{
		quiet: quiet, maxAge: maxAge, fixed: fixed,
		first: now, last: now, limit: now.Add(maxAge),
	}
}

func (w *Window) Touch(now time.Time) {
	if now.After(w.last) {
		w.last = now
	}
}

// Rebase swaps in a shortened timing profile while keeping the batch's
// accepted history. The quiet anchor follows the mode of the replacement:
// a quiet window measures from the most recent record, a deadline window
// from the first accepted record. The hard limit always starts at the
// original first-accept timestamp so aging records cannot be extended.
func (w *Window) Rebase(now time.Time, quiet, maxAge time.Duration, fixed bool) {
	w.quiet, w.maxAge, w.fixed = quiet, maxAge, fixed
	w.limit = w.first.Add(maxAge)
	if now.After(w.last) {
		w.last = now
	}
}

func (w Window) Deadline() time.Time {
	start := w.last
	if w.fixed {
		start = w.first
	}
	soft := start.Add(w.quiet)
	if w.limit.Before(soft) {
		return w.limit
	}
	return soft
}

type WindowView struct {
	First     time.Time `json:"first"`
	Last      time.Time `json:"last"`
	Deadline  time.Time `json:"deadline"`
	HardLimit time.Time `json:"hard_limit"`
}

func (w Window) View() WindowView {
	return WindowView{w.first, w.last, w.Deadline(), w.limit}
}
