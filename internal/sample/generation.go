package sample

import "sort"

// GenerationSamples holds the part of a sampling interval that belongs to
// one policy generation. Batches are attributed to the generation captured
// when they were sealed, so a batch produced under an older generation keeps
// counting for that generation even when its initial write, retry, or
// terminal receipt happens after a newer generation was published.
//
// Every field above is a difference between two checkpoints, so a sample is
// placed in the interval in which the underlying event (first write, data
// write syscall, head measurement, or receipt) actually occurred. Summing a
// field across generations for one interval reproduces the matching
// interval total.
type GenerationSamples struct {
	Generation       uint64             `json:"generation"`
	SentBatches      uint64             `json:"sent_batches"`
	SentRecords      uint64             `json:"sent_records"`
	RetryWrites      uint64             `json:"retry_writes"`
	ConfirmedRecords uint64             `json:"confirmed_records"`
	ExhaustedBatches uint64             `json:"exhausted_batches"`
	AbandonedBatches uint64             `json:"abandoned_batches"`
	Data             IOCounts           `json:"data"`
	Retry            IOCounts           `json:"retry"`
	BatchHead        WindowDistribution `json:"batch_head"`
	Ack              WindowDistribution `json:"ack"`
}

func (g GenerationSamples) empty() bool {
	return g.SentBatches == 0 && g.SentRecords == 0 && g.RetryWrites == 0 &&
		g.ConfirmedRecords == 0 && g.ExhaustedBatches == 0 && g.AbandonedBatches == 0 &&
		g.Data.Calls == 0 && g.Data.Bytes == 0 && g.Retry.Calls == 0 && g.Retry.Bytes == 0 &&
		g.BatchHead.Count == 0 && g.Ack.Count == 0
}

func diffIO(last, first IOCounts) IOCounts {
	return IOCounts{
		Calls:       last.Calls - first.Calls,
		Bytes:       last.Bytes - first.Bytes,
		Short:       last.Short - first.Short,
		Empty:       last.Empty - first.Empty,
		WouldBlock:  last.WouldBlock - first.WouldBlock,
		Interrupted: last.Interrupted - first.Interrupted,
		Errors:      last.Errors - first.Errors,
	}
}

// changedGenerations reports the per-generation portion of one interval in
// ascending generation order. Generations whose activity falls entirely
// outside the interval are omitted so the report stays focused on the
// generations that actually produced work between the two checkpoints.
func changedGenerations(last, first map[uint64]generationData) []GenerationSamples {
	if len(last) == 0 {
		return nil
	}
	generations := make([]uint64, 0, len(last))
	for generation := range last {
		generations = append(generations, generation)
	}
	sort.Slice(generations, func(i, j int) bool { return generations[i] < generations[j] })
	out := make([]GenerationSamples, 0, len(generations))
	for _, generation := range generations {
		now, before := last[generation], first[generation]
		sample := GenerationSamples{
			Generation:       generation,
			SentBatches:      now.totals.sentBatches - before.totals.sentBatches,
			SentRecords:      now.totals.sentRecords - before.totals.sentRecords,
			RetryWrites:      now.totals.retryWrites - before.totals.retryWrites,
			ConfirmedRecords: now.totals.confirmedRecords - before.totals.confirmedRecords,
			ExhaustedBatches: now.totals.exhaustedBatches - before.totals.exhaustedBatches,
			AbandonedBatches: now.totals.abandonedBatches - before.totals.abandonedBatches,
			Data:             diffIO(now.io.data, before.io.data),
			Retry:            diffIO(now.io.retry, before.io.retry),
			BatchHead:        diffDistribution(now.latency.head, before.latency.head),
			Ack:              diffDistribution(now.latency.ack, before.latency.ack),
		}
		if sample.empty() {
			continue
		}
		out = append(out, sample)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
