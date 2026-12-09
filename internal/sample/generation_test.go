package sample

import (
	"testing"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
)

func generationFrame(batch, generation uint64, stream string, seq uint64, accepted time.Time) aggregate.Frame {
	return aggregate.Frame{
		ID: batch, Stream: stream,
		Records:   []aggregate.Record{{Sequence: seq, Payload: "p", Accepted: accepted}},
		Selection: policy.Selection{Generation: generation, Profile: policy.DefaultConfig().Default},
		Sealed:    accepted, Cause: aggregate.CauseDeadline, Bytes: 33,
	}
}

func sumGeneration(samples []GenerationSamples, pick func(GenerationSamples) uint64) uint64 {
	var total uint64
	for _, sample := range samples {
		total += pick(sample)
	}
	return total
}

// TestGenerationAttributionAcrossIntervals mirrors the reported scenario: a
// batch sealed under the old policy is delayed and retried while a batch
// produced under the new policy arrives first. Each contribution must land in
// the interval where it happened, a cross-interval confirmation must stay on
// the original batch's generation, and per-generation sums must reconcile with
// the interval totals.
func TestGenerationAttributionAcrossIntervals(t *testing.T) {
	clock := time.Unix(1000, 0)
	now := func() time.Time { return clock }
	collector := New(4242, clock, 8)
	collector.Open(1, "peer", clock)
	windows := NewWindows(collector, now)

	windowA, err := windows.Begin("sample", 1)
	if err != nil {
		t.Fatal(err)
	}

	// Old generation seals and sends first, but is not confirmed yet.
	clock = clock.Add(50 * time.Millisecond)
	oldB := generationFrame(1, 1, "old", 1, clock.Add(-10*time.Millisecond))
	collector.IO(1, IOCall{Lane: Data, Asked: 3, Bytes: 3, Result: OK, Generation: 1})
	collector.Sent(1, receipt.Attempt{Frame: oldB, Number: 1}, clock)

	// New generation publishes; its batch arrives and is confirmed first.
	clock = clock.Add(10 * time.Millisecond)
	newB := generationFrame(2, 2, "new", 1, clock)
	collector.IO(1, IOCall{Lane: Data, Asked: 3, Bytes: 3, Result: OK, Generation: 2})
	collector.Sent(1, receipt.Attempt{Frame: newB, Number: 1}, clock)
	clock = clock.Add(20 * time.Millisecond)
	collector.Final(1, receipt.Result{
		Batch: 2, Stream: "new", First: 1, Last: 1, Generation: 2, State: receipt.Confirmed,
		Attempts: 1, Ended: clock, FirstWrite: newB.Records[0].Accepted, Records: 1,
	})

	clock = clock.Add(20 * time.Millisecond)
	endedA, err := windows.End(windowA.ID)
	if err != nil {
		t.Fatal(err)
	}
	if endedA.Sample == nil {
		t.Fatal("window A sample missing")
	}
	sampleA := *endedA.Sample

	// Interval B: the old batch is retried and only then confirmed. This
	// confirmation is cross-interval and must stay on generation 1.
	windowB, err := windows.Begin("later", 1)
	if err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(100 * time.Millisecond)
	collector.IO(1, IOCall{Lane: Retry, Asked: 3, Bytes: 3, Result: OK, Generation: 1})
	collector.Sent(1, receipt.Attempt{Frame: oldB, Number: 2}, clock)
	clock = clock.Add(50 * time.Millisecond)
	collector.Final(1, receipt.Result{
		Batch: 1, Stream: "old", First: 1, Last: 1, Generation: 1, State: receipt.Confirmed,
		Attempts: 2, Ended: clock, FirstWrite: oldB.Records[0].Accepted, Records: 1,
	})
	endedB, err := windows.End(windowB.ID)
	if err != nil {
		t.Fatal(err)
	}
	sampleB := *endedB.Sample

	// Interval A holds both generations; the old batch contributed its send,
	// head latency and data write, the new batch contributed send, head,
	// data write, and confirmation.
	if len(sampleA.Generations) != 2 {
		t.Fatalf("interval A generations: %+v", sampleA.Generations)
	}
	old := findGeneration(t, sampleA.Generations, 1)
	if old.SentBatches != 1 || old.SentRecords != 1 || old.ConfirmedRecords != 0 ||
		old.Data.Calls != 1 || old.Data.Bytes != 3 || old.BatchHead.Count != 1 {
		t.Fatalf("generation 1 in interval A: %+v", old)
	}
	newer := findGeneration(t, sampleA.Generations, 2)
	if newer.SentBatches != 1 || newer.ConfirmedRecords != 1 || newer.Ack.Count != 1 ||
		newer.Data.Calls != 1 || newer.BatchHead.Count != 1 {
		t.Fatalf("generation 2 in interval A: %+v", newer)
	}

	// Interval B holds only generation 1: its retry write, retry-lane write
	// call and late confirmation.
	if len(sampleB.Generations) != 1 {
		t.Fatalf("interval B generations: %+v", sampleB.Generations)
	}
	late := findGeneration(t, sampleB.Generations, 1)
	if late.RetryWrites != 1 || late.Retry.Calls != 1 || late.ConfirmedRecords != 1 ||
		late.Ack.Count != 1 || late.SentBatches != 0 || late.Data.Calls != 0 {
		t.Fatalf("generation 1 in interval B: %+v", late)
	}

	// Per-generation sums reconcile exactly with the interval totals.
	checkReconciles(t, "A", sampleA)
	checkReconciles(t, "B", sampleB)

	// A settled window sample must remain readable after the event ring wraps.
	for i := 0; i < 32; i++ {
		collector.Journal.Append(Event{At: clock, Kind: "filler", Session: 1})
	}
	after, err := windows.Read(windowA.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	if after.Sample == nil || len(after.Sample.Generations) != 2 {
		t.Fatalf("settled sample lost after journal wrap: %+v", after.Sample)
	}
}

func findGeneration(t *testing.T, samples []GenerationSamples, generation uint64) GenerationSamples {
	t.Helper()
	for _, sample := range samples {
		if sample.Generation == generation {
			return sample
		}
	}
	t.Fatalf("generation %d missing from %+v", generation, samples)
	return GenerationSamples{}
}

func checkReconciles(t *testing.T, interval string, sample Interval) {
	t.Helper()
	fields := []struct {
		name     string
		samples  uint64
		interval uint64
	}{
		{"sent_batches", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.SentBatches }), sample.Counts.SentBatches},
		{"sent_records", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.SentRecords }), sample.Counts.SentRecords},
		{"retry_writes", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.RetryWrites }), sample.Counts.RetryWrites},
		{"confirmed_records", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.ConfirmedRecords }), sample.Counts.ConfirmedRecords},
		{"exhausted_batches", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.ExhaustedBatches }), sample.Counts.ExhaustedBatches},
		{"abandoned_batches", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.AbandonedBatches }), sample.Counts.AbandonedBatches},
		{"data_calls", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.Data.Calls }), sample.IO.Data.Calls},
		{"data_bytes", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.Data.Bytes }), sample.IO.Data.Bytes},
		{"retry_calls", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.Retry.Calls }), sample.IO.Retry.Calls},
		{"batch_head_samples", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.BatchHead.Count }), sample.Latency.BatchHead.Count},
		{"ack_samples", sumGeneration(sample.Generations, func(g GenerationSamples) uint64 { return g.Ack.Count }), sample.Latency.Ack.Count},
	}
	for _, field := range fields {
		if field.samples != field.interval {
			t.Errorf("interval %s: %s per-generation sum %d != interval total %d",
				interval, field.name, field.samples, field.interval)
		}
	}
}
