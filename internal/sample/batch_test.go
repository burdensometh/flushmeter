package sample

import (
	"testing"
	"time"
)

func TestBatchRingBoundsAndEviction(t *testing.T) {
	collector := New(1, time.Unix(1, 0), 64)
	for batch := uint64(1); batch <= batchHistory+8; batch++ {
		collector.Note(Event{Kind: "sent", Session: 1, Batch: batch, Attempt: 1, Calls: 2, WireBytes: 100, Asked: 100})
		collector.Note(Event{Kind: "receipt", Session: 1, Batch: batch, Reason: "confirmed", ReplyWriteCalls: 1, ReplyWriteBytes: 40})
	}
	if got := len(collector.batches.entries); got != batchHistory {
		t.Fatalf("ring size is fixed at %d, got %d", batchHistory, got)
	}
	if _, ok := collector.batchEvidence(1, 1); ok {
		t.Fatal("oldest batches should be evicted")
	}
	if evidence, ok := collector.batchEvidence(1, batchHistory+8); !ok || len(evidence.Attempts) != 1 {
		t.Fatalf("newest batch missing: %+v", evidence)
	}
	recent := collector.recentBatches(1, 3)
	if len(recent) != 3 || recent[0].Batch != batchHistory+8 {
		t.Fatalf("recent batches should be newest first: %+v", recent)
	}
}

func TestBatchTimelineReconcilesGroupsAndReply(t *testing.T) {
	collector := New(1, time.Unix(1, 0), 16)
	const session, batch = 7, 9
	collector.Note(Event{Kind: "sent", Session: session, Batch: batch, Stream: "s", Attempt: 1,
		First: 1, Last: 3, Generation: 4, Calls: 3, WireBytes: 480, Asked: 480})
	collector.Note(Event{Kind: "sent", Session: session, Batch: batch, Stream: "s", Attempt: 2,
		Calls: 2, WireBytes: 480, Asked: 480})
	collector.Note(Event{Kind: "frame_write_failure", Session: session, Batch: batch, Attempt: 3,
		Calls: 1, WireBytes: 200, Asked: 480, Reason: "socket_timeout"})
	collector.Note(Event{Kind: "receipt", Session: session, Batch: batch, Stream: "s", Attempt: 2,
		Reason: "write_failed", ReplyWriteCalls: 1, ReplyWriteBytes: 60, ReplyAsked: 60})

	timeline, ok := collector.BatchTimeline(session, batch)
	if !ok {
		t.Fatal("evidence not retained")
	}
	if timeline.InitialWrites.Calls != 3 || timeline.InitialWrites.Bytes != 480 {
		t.Fatalf("initial writes: %+v", timeline.InitialWrites)
	}
	if timeline.RetryWrites.Calls != 2 || timeline.RetryWrites.Bytes != 480 {
		t.Fatalf("retry writes: %+v", timeline.RetryWrites)
	}
	if timeline.FailureWrites.Calls != 1 || timeline.FailureWrites.Bytes != 200 || timeline.FailureWrites.Asked != 480 {
		t.Fatalf("partial failure writes: %+v", timeline.FailureWrites)
	}
	if timeline.Writes.Calls != 6 || timeline.Writes.Bytes != 1160 {
		t.Fatalf("frame totals: %+v", timeline.Writes)
	}
	if timeline.Reply == nil || timeline.Reply.Calls != 1 || timeline.Reply.Bytes != 60 {
		t.Fatalf("reply writes: %+v", timeline.Reply)
	}
	if timeline.State != "write_failed" || timeline.Ended == nil || timeline.First != 1 || timeline.Last != 3 {
		t.Fatalf("terminal metadata: %+v", timeline)
	}
	if len(timeline.Attempts) != 3 || !timeline.Attempts[2].incomplete() {
		t.Fatalf("attempt list: %+v", timeline.Attempts)
	}
}

func TestBatchTimelineFallsBackToJournalEvents(t *testing.T) {
	collector := New(1, time.Unix(1, 0), 512)
	// Evict batch 1 from the evidence ring while its journal events survive.
	collector.Note(Event{Kind: "sent", Session: 1, Batch: 1, Attempt: 1, Calls: 2, WireBytes: 90, Asked: 90})
	for batch := uint64(2); batch <= batchHistory+1; batch++ {
		collector.Note(Event{Kind: "sent", Session: 1, Batch: batch, Attempt: 1, Calls: 1, WireBytes: 10})
	}
	timeline, ok := collector.BatchTimeline(1, 1)
	if !ok {
		t.Fatalf("journal events should keep the batch visible: %+v", timeline)
	}
	if timeline.InitialWrites.Calls != 2 || timeline.InitialWrites.Bytes != 90 {
		t.Fatalf("derived timeline: %+v", timeline.InitialWrites)
	}
	if _, evicted := collector.batchEvidence(1, 1); evicted {
		t.Fatal("batch 1 should have left the bounded evidence ring")
	}
}

func TestBatchAttemptIncomplete(t *testing.T) {
	attempt := BatchAttempt{Attempt: 1, Complete: false, Calls: 1, Bytes: 12, Asked: 40}
	if !attempt.incomplete() {
		t.Fatal("attempt should be incomplete")
	}
	if (BatchAttempt{Attempt: 1, Complete: true}).incomplete() {
		t.Fatal("completed attempt should not be incomplete")
	}
}
