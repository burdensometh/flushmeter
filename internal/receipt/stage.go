package receipt

import "time"

// ActiveHead identifies the oldest delivery still waiting for a receipt.
// FirstWrite is the moment the complete first data frame was handed to the
// socket; Accepted is the acceptance time of the batch's oldest record.
type ActiveHead struct {
	Batch      uint64    `json:"batch"`
	Stream     string    `json:"stream"`
	FirstSeq   uint64    `json:"first_seq"`
	Accepted   time.Time `json:"accepted"`
	FirstWrite time.Time `json:"first_write"`
	Attempts   int       `json:"attempts"`
	Due        time.Time `json:"due"`
}

// ActiveStage returns the records, batches and logical bytes currently held
// for receipts, plus the oldest active delivery. The map scan is bounded by
// the configured in-flight batch limit; record counts are maintained O(1).
func (l *Ledger) ActiveStage() (records int, batches int, bytes int, oldest *ActiveHead) {
	var oldestDelivery *Delivery
	for _, delivery := range l.active {
		if oldestDelivery == nil || delivery.FirstWrite.Before(oldestDelivery.FirstWrite) ||
			(delivery.FirstWrite.Equal(oldestDelivery.FirstWrite) && delivery.Frame.ID < oldestDelivery.Frame.ID) {
			oldestDelivery = delivery
		}
	}
	if oldestDelivery != nil {
		frame := oldestDelivery.Frame
		oldest = &ActiveHead{
			Batch: frame.ID, Stream: frame.Stream, FirstSeq: frame.First(),
			Accepted:   frame.Records[0].Accepted,
			FirstWrite: oldestDelivery.FirstWrite,
			Attempts:   oldestDelivery.Attempts,
			Due:        oldestDelivery.Due,
		}
	}
	return l.records, len(l.active), l.bytes, oldest
}

// ActiveRecords is the number of records in batches awaiting receipts.
func (l *Ledger) ActiveRecords() int {
	return l.records
}
