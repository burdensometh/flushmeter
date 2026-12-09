package transport

import (
	"errors"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/receipt"
	"flushmeter/internal/sample"
	"flushmeter/internal/schedule"
)

func (s *session) command(command Command) error {
	now := s.server.clock.Now()
	switch command.Op {
	case "pub":
		return s.publish(command, now)
	case "ack", "nack":
		return s.answer(command, now)
	case "flush":
		return s.flush(command.Stream, now)
	case "ping":
		return s.writeControl(Message{
			Type: "pong", Token: command.Token, Session: s.id, Generation: s.policy.Generation,
			Queued: s.queue.Counts().Records(), InFlight: s.ledger.View(false).Active,
		})
	case "status":
		return s.progress(command)
	case "close":
		return s.startDrain(now)
	default:
		return s.writeNotice("session_state", "hello can only identify a new connection")
	}
}

func (s *session) publish(command Command, now time.Time) error {
	if !s.drainAt.IsZero() {
		return s.writeNotice("draining", "session no longer accepts records")
	}
	selection := s.policy.Resolve(command.Stream)
	changed, err := s.queue.Accept(now, command.Stream, command.Sequence, *command.Payload, selection)
	if err != nil {
		var failure *aggregate.InputError
		if !errors.As(err, &failure) {
			return err
		}
		s.server.collector.Rejected(s.id, command.Stream, failure.Code, now)
		return s.writeControl(Message{
			Type: "error", Code: failure.Code, Detail: failure.Detail, Stream: command.Stream, Expected: failure.Expected,
		})
	}
	s.server.collector.Accepted(s.id)
	return s.applyChange(changed)
}

func (s *session) flush(stream string, now time.Time) error {
	var changes []aggregate.Mutation
	if stream == "" {
		changes = s.queue.FlushAll(now, aggregate.CauseManual)
	} else {
		changes = []aggregate.Mutation{s.queue.Flush(now, stream, aggregate.CauseManual)}
	}
	total := 0
	for _, change := range changes {
		if err := s.applyChange(change); err != nil {
			return err
		}
		total += change.SealedBatches
	}
	return s.writeControl(Message{Type: "flushed", Stream: stream, SealedBatches: total})
}

func (s *session) startDrain(now time.Time) error {
	if s.drainAt.IsZero() {
		s.drainAt = now.Add(s.server.options.DrainTimeout)
		for _, change := range s.queue.FlushAll(now, aggregate.CauseDrain) {
			if err := s.applyChange(change); err != nil {
				return err
			}
		}
	}
	return s.writeControl(Message{
		Type: "draining", Queued: s.queue.Counts().Records(), InFlight: s.ledger.View(false).Active,
	})
}

func (s *session) applyChange(change aggregate.Mutation) error {
	if change.SealedBatches > 0 {
		s.server.collector.Sealed(s.id, change)
	}
	key := schedule.FlushKey(change.Stream)
	if change.Deadline.IsZero() {
		s.deadlines.Cancel(key)
		return nil
	}
	return s.deadlines.Arm(key, change.Deadline)
}

func (s *session) answer(command Command, now time.Time) error {
	var reply receipt.Reply
	if command.Op == "ack" {
		reply = s.ledger.Ack(command.Batch, command.Last, now)
	} else {
		reply = s.ledger.Nack(command.Batch, command.Last, now)
	}
	if !reply.RetryAt.IsZero() {
		if err := s.deadlines.Arm(schedule.RetryKey(command.Batch), reply.RetryAt); err != nil {
			return err
		}
	}
	message := Message{Type: "receipt", Batch: command.Batch, Last: command.Last, Outcome: reply.Outcome}
	if reply.Final != nil {
		message.Stream = reply.Final.Stream
		message.State = reply.Final.State
	}
	// The control response is written before the terminal result is published
	// so the receipt event can carry both the frame writes and this reply's
	// own write cost. The ledger already holds the terminal state, so the
	// result is published even when the reply write fails.
	stats, writeErr := s.writeControlStats(message)
	written := sample.WriteStats{}
	if writeErr == nil {
		// On failure the partial reply writes already belong to the
		// control_write_failure event, so passing nothing keeps them from
		// being counted twice.
		written = stats
	}
	s.noteReceiptReply(command, reply, written)
	if reply.Outcome == receipt.Accepted || reply.Outcome == receipt.NoRetry {
		s.registerFinal(reply.Final, written)
	}
	return writeErr
}

func (s *session) registerFinal(result *receipt.Result, reply sample.WriteStats) {
	if result == nil {
		return
	}
	s.deadlines.Cancel(schedule.RetryKey(result.Batch))
	s.server.collector.Final(s.id, *result, reply)
}

func (s *session) pump() (bool, error) {
	for budget := s.server.options.WorkBurst; budget > 0; budget-- {
		now := s.server.clock.Now()
		if !s.drainAt.IsZero() && !s.drainAt.After(now) {
			return false, nil
		}
		if event, ok := s.deadlines.PopDue(now); ok {
			if err := s.onDeadline(event, now); err != nil {
				return false, err
			}
			continue
		}
		frame, ok := s.queue.Take(s.ledger.CanStart)
		if !ok {
			return false, nil
		}
		if err := s.ledger.Begin(frame); err != nil {
			return false, err
		}
		attempt, err := s.ledger.FirstAttempt(frame.ID)
		if err != nil {
			return false, err
		}
		if err := s.writeAttempt(attempt); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s *session) onDeadline(event schedule.Event, now time.Time) error {
	s.lag.Record(event.At, now)
	s.server.collector.Scheduled(s.id, event.At, now)
	if event.Key.Kind == schedule.Flush {
		return s.applyChange(s.queue.Expire(now, event.Key.Stream))
	}
	attempt, final, ok := s.ledger.ReadyRetry(event.Key.Batch, now)
	if final != nil {
		stats, err := s.writeControlStats(Message{
			Type: "delivery", Batch: final.Batch, Stream: final.Stream, First: final.First, Last: final.Last, State: final.State,
		})
		written := sample.WriteStats{}
		if err == nil {
			written = stats
		}
		s.registerFinal(final, written)
		return err
	}
	if ok {
		return s.writeAttempt(attempt)
	}
	return nil
}

func (s *session) writeAttempt(attempt receipt.Attempt) error {
	lane := sample.Data
	if attempt.Number > 1 {
		lane = sample.Retry
	}
	id := attempt.Frame.ID
	stats, err := s.write(frameMessage(attempt), lane)
	if err != nil {
		s.registerFinal(s.ledger.FailWrite(id, s.server.clock.Now(), receiptStats(stats)), sample.WriteStats{})
		return err
	}
	sent := s.server.clock.Now()
	next, err := s.ledger.WriteComplete(id, sent, receiptStats(stats))
	if err != nil {
		return err
	}
	s.server.collector.Sent(s.id, attempt, sent, stats)
	return s.deadlines.Arm(schedule.RetryKey(id), next)
}

func receiptStats(stats sample.WriteStats) receipt.WriteStats {
	return receipt.WriteStats{Calls: stats.Calls, Bytes: stats.Bytes, Asked: stats.Asked}
}

func (s *session) write(message Message, lane sample.Lane) (sample.WriteStats, error) {
	packet, err := encodeMessage(message)
	if err != nil {
		return sample.WriteStats{}, err
	}
	stats, err := s.socket.send(packet, lane)
	if err != nil {
		s.noteWriteFailure(message, lane, stats, err)
	}
	return stats, err
}

func (s *session) writeNotice(code, detail string) error {
	return s.writeControl(Message{Type: "error", Code: code, Detail: detail})
}

func (s *session) writeControl(message Message) error {
	_, err := s.write(message, sample.Control)
	return err
}

// writeControlStats writes a control response and reports its socket cost,
// allowing a receipt response to be reconciled against the batch it answers.
func (s *session) writeControlStats(message Message) (sample.WriteStats, error) {
	return s.write(message, sample.Control)
}
