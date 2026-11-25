package schedule

import "time"

type Backoff struct {
	initial time.Duration
	ceiling time.Duration
}

func RetryCadence(initial, ceiling time.Duration) Backoff {
	if ceiling < initial {
		ceiling = initial
	}
	return Backoff{initial, ceiling}
}

// After returns the next confirmation deadline following an actual write.
// Attempts include the initial write, so the first gap equals initial.
func (b Backoff) After(sent time.Time, attempts int) time.Time {
	delay := b.initial
	for step := 1; step < attempts && delay < b.ceiling; step++ {
		if delay > b.ceiling/2 {
			delay = b.ceiling
			break
		}
		delay *= 2
	}
	return sent.Add(delay)
}

type Lag struct {
	seen uint64
	late uint64
	max  time.Duration
}

func (lag *Lag) Record(deadline, handled time.Time) {
	lag.seen++
	delay := handled.Sub(deadline)
	if delay > 0 {
		lag.late++
	}
	if delay > lag.max {
		lag.max = delay
	}
}

type LagView struct {
	Seen            uint64 `json:"seen"`
	Late            uint64 `json:"late"`
	MaxMicroseconds int64  `json:"max_us"`
}

func (lag Lag) View() LagView {
	return LagView{lag.seen, lag.late, lag.max.Microseconds()}
}
