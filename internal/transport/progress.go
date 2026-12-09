package transport

import (
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/receipt"
)

type Progress struct {
	Draining       bool                    `json:"draining"`
	DrainDeadline  *time.Time              `json:"drain_deadline,omitempty"`
	Queued         aggregate.Counts        `json:"queued"`
	ActiveBatches  int                     `json:"active_batches"`
	Backlog        *BacklogReport          `json:"backlog,omitempty"`
	Stream         *aggregate.StreamCounts `json:"stream,omitempty"`
	StreamInFlight *receipt.Pending        `json:"stream_in_flight,omitempty"`
	StreamDelivery *receipt.StreamProgress `json:"stream_delivery,omitempty"`
	Lookup         *receipt.Lookup         `json:"lookup,omitempty"`
}

func (s *session) progress(command Command) error {
	report := s.buildBacklog(s.server.clock.Now(), false)
	result := Progress{
		Queued:        s.queue.Counts(),
		ActiveBatches: s.ledger.View(false).Active,
		Draining:      !s.drainAt.IsZero(),
		Backlog:       &report,
	}
	if result.Draining {
		deadline := s.drainAt
		result.DrainDeadline = &deadline
	}
	if command.Stream != "" {
		if stream, known := s.queue.Progress(command.Stream); known {
			result.Stream = &stream
		}
		result.StreamInFlight = s.ledger.Stream(command.Stream)
		result.StreamDelivery = s.ledger.StreamProgress(command.Stream)
	}
	if command.Batch != 0 {
		view := s.ledger.Find(command.Batch)
		if command.Stream != "" && !matchingStream(view, command.Stream) {
			view = receipt.Lookup{Batch: command.Batch}
		}
		result.Lookup = &view
	}
	return s.writeControl(Message{
		Type: "status", Stream: command.Stream, Token: command.Token, Session: s.id,
		Generation: s.policy.Generation, Progress: &result,
	})
}

func matchingStream(view receipt.Lookup, name string) bool {
	if view.Pending != nil {
		return view.Pending.Stream == name
	}
	return view.Terminal != nil && view.Terminal.Stream == name
}
