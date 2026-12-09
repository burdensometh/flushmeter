package transport

import (
	"sort"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/schedule"
)

// canStart decides whether a ready frame may take a receipt slot. A paused
// stream is skipped without blocking the streams behind it: Take walks
// per-stream prefixes, so the other streams of the same session keep flowing.
func (s *session) canStart(frame aggregate.Frame) bool {
	if _, paused := s.paused[frame.Stream]; paused {
		return false
	}
	return s.ledger.CanStart(frame)
}

func (s *session) isPaused(stream string) bool {
	_, paused := s.paused[stream]
	return paused
}

// pauseStream suspends outbound delivery for one stream. Batches already sent
// stay in flight and remain confirmable; new compliant records keep queueing
// inside the normal limits. Repeating the pause changes nothing.
func (s *session) pauseStream(stream string) bool {
	if _, exists := s.paused[stream]; exists {
		return false
	}
	s.paused[stream] = struct{}{}
	return true
}

// resumeStream re-enables a paused stream. Retries whose deadlines fired during
// the suspension are re-armed at now, so the existing deadline path resends
// them in stream order ahead of any later batches. Repeating a resume without
// a pause is a no-op.
//
// The state change is transactional: the stream stays paused and every batch
// stays parked until all re-arms succeed. If an Arm fails, the already-armed
// deadlines are canceled and parked again, so a later resume can retry instead
// of stranding an in-flight delivery with no wake.
func (s *session) resumeStream(stream string, now time.Time) (bool, error) {
	if _, exists := s.paused[stream]; !exists {
		return false, nil
	}
	batches := s.heldBatches(stream)
	armed := make([]uint64, 0, len(batches))
	for _, batch := range batches {
		if err := s.deadlines.Arm(schedule.RetryKey(batch), now); err != nil {
			for _, done := range armed {
				s.deadlines.Cancel(schedule.RetryKey(done))
				s.heldRetries[done] = struct{}{}
			}
			s.heldRetries[batch] = struct{}{}
			return true, err
		}
		armed = append(armed, batch)
	}
	for _, batch := range batches {
		delete(s.heldRetries, batch)
	}
	delete(s.paused, stream)
	return true, nil
}

// heldBatches returns the retry batches currently parked for a paused stream.
func (s *session) heldBatches(stream string) []uint64 {
	var batches []uint64
	for id := range s.heldRetries {
		if s.ledger.BatchStream(id) == stream {
			batches = append(batches, id)
		}
	}
	sort.Slice(batches, func(i, j int) bool { return batches[i] < batches[j] })
	return batches
}

// holdRetry parks an in-flight batch whose retry deadline fired while its
// stream was paused. The delivery stays in the ledger untouched; nothing is
// written to the peer.
func (s *session) holdRetry(batch uint64) {
	s.heldRetries[batch] = struct{}{}
}

// releaseHeldOnFinal removes a parked entry when its batch terminates while
// still paused (for example a late acknowledgment), so no stale id survives.
func (s *session) releaseHeldOnFinal(batch uint64) {
	delete(s.heldRetries, batch)
}
