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
	case "pause":
		return s.pause(command, now)
	case "resume":
		return s.resume(command, now)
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

func (s *session) pause(command Command, now time.Time) error {
	if len(s.paused) >= s.server.options.Aggregate.Streams && !s.isPaused(command.Stream) {
		return s.writeControl(Message{
			Type: "error", Code: "stream_limit", Detail: "paused stream limit reached", Stream: command.Stream,
		})
	}
	if s.pauseStream(command.Stream) {
		s.server.collector.Journal.Append(sample.Event{
			At: now, Kind: "operator_action", Session: s.id, Stream: command.Stream,
			Reason: "pause", Generation: s.policy.Generation,
		})
	}
	return s.writeControl(Message{Type: "paused", Stream: command.Stream})
}

func (s *session) resume(command Command, now time.Time) error {
	changed, err := s.resumeStream(command.Stream, now)
	if err != nil {
		return err
	}
	if changed {
		s.server.collector.Journal.Append(sample.Event{
			At: now, Kind: "operator_action", Session: s.id, Stream: command.Stream,
			Reason: "resume", Generation: s.policy.Generation,
		})
		// Belt-and-suspenders: the loop already re-pumps on the next select
		// wake, this just guarantees an immediate pass for the unblocked work.
		s.notifyKick()
	}
	return s.writeControl(Message{Type: "resumed", Stream: command.Stream})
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
	s.noteReceiptReply(command, reply)
	if reply.Outcome == receipt.Accepted || reply.Outcome == receipt.NoRetry {
		s.registerFinal(reply.Final)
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
	return s.writeControl(message)
}

func (s *session) registerFinal(result *receipt.Result) {
	if result == nil {
		return
	}
	s.deadlines.Cancel(schedule.RetryKey(result.Batch))
	s.releaseHeldOnFinal(result.Batch)
	s.server.collector.Final(s.id, *result)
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
		frame, ok := s.queue.Take(s.canStart)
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
	batch := event.Key.Batch
	if s.isPaused(s.ledger.BatchStream(batch)) {
		// The stream is suspended: keep the delivery in flight and park its
		// retry until resume instead of writing while the peer stopped intake.
		s.holdRetry(batch)
		return nil
	}
	attempt, final, ok := s.ledger.ReadyRetry(batch, now)
	if final != nil {
		s.registerFinal(final)
		return s.writeControl(Message{
			Type: "delivery", Batch: final.Batch, Stream: final.Stream, First: final.First, Last: final.Last, State: final.State,
		})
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
	if err := s.write(frameMessage(attempt), lane); err != nil {
		s.registerFinal(s.ledger.FailWrite(id, s.server.clock.Now()))
		return err
	}
	sent := s.server.clock.Now()
	next, err := s.ledger.WriteComplete(id, sent)
	if err != nil {
		return err
	}
	s.server.collector.Sent(s.id, attempt, sent)
	return s.deadlines.Arm(schedule.RetryKey(id), next)
}

func (s *session) write(message Message, lane sample.Lane) error {
	packet, err := encodeMessage(message)
	if err != nil {
		return err
	}
	err = s.socket.send(packet, lane)
	if err != nil {
		s.noteWriteFailure(message, lane, err)
	}
	return err
}

func (s *session) writeNotice(code, detail string) error {
	return s.writeControl(Message{Type: "error", Code: code, Detail: detail})
}

func (s *session) writeControl(message Message) error {
	return s.write(message, sample.Control)
}
