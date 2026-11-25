package receipt

import "time"

type SequenceRange struct {
	First uint64 `json:"first_seq"`
	Last  uint64 `json:"last_seq"`
}

type StreamProgress struct {
	LastTerminal        uint64         `json:"last_terminal"`
	LastConfirmed       uint64         `json:"last_confirmed"`
	ConfirmedPrefix     uint64         `json:"confirmed_prefix"`
	ConfirmedRecords    uint64         `json:"confirmed_records"`
	NonconfirmedRecords uint64         `json:"nonconfirmed_records"`
	TerminalBatches     uint64         `json:"terminal_batches"`
	LastTerminalState   State          `json:"last_terminal_state"`
	LastTerminalAt      time.Time      `json:"last_terminal_at"`
	FirstGap            *SequenceRange `json:"first_gap,omitempty"`
}

func (l *Ledger) recordProgress(result Result) {
	view := l.progress[result.Stream]
	if view == nil {
		view = &StreamProgress{}
		l.progress[result.Stream] = view
	}
	view.TerminalBatches++
	view.LastTerminal = result.Last
	view.LastTerminalAt = result.Ended
	view.LastTerminalState = result.State
	if result.State == Confirmed {
		view.LastConfirmed = result.Last
		view.ConfirmedRecords += uint64(result.Records)
		if view.FirstGap == nil && result.First == view.ConfirmedPrefix+1 {
			view.ConfirmedPrefix = result.Last
		}
		return
	}
	view.NonconfirmedRecords += uint64(result.Records)
	if view.FirstGap == nil {
		view.FirstGap = &SequenceRange{First: result.First, Last: result.Last}
	}
}

func (l *Ledger) StreamProgress(name string) *StreamProgress {
	view := l.progress[name]
	if view == nil {
		return nil
	}
	copyOfView := *view
	return &copyOfView
}
