package sample

import "time"

type checkpoint struct {
	at          time.Time
	event       uint64
	io          [laneCount]IOCounts
	total       Totals
	latency     series
	generations map[uint64]generationData
	active      bool
}

func cloneGenerations(source map[uint64]*generationData) map[uint64]generationData {
	out := make(map[uint64]generationData, len(source))
	for generation, slot := range source {
		out[generation] = *slot
	}
	return out
}

func (c *Collector) checkpoint(now time.Time, session uint64) (checkpoint, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	reading := checkpoint{at: now, event: c.Journal.cursor()}
	if session == 0 {
		reading.io = c.io
		reading.total = c.totals
		reading.latency = c.latency
		reading.generations = cloneGenerations(c.generations)
		reading.active = true
		return reading, true
	}
	state := c.sessions[session]
	if state == nil {
		return checkpoint{}, false
	}
	reading.io = state.io
	reading.total = state.totals
	reading.latency = state.latency
	reading.generations = cloneGenerations(state.generations)
	reading.active = state.state.Closed == nil
	return reading, true
}

func (j *Journal) cursor() uint64 {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.sequence
}

type Changes struct {
	ConnectionsOpened    uint64 `json:"connections_opened"`
	ConnectionsClosed    uint64 `json:"connections_closed"`
	ConnectionsLost      uint64 `json:"connections_lost"`
	AcceptedRecords      uint64 `json:"accepted_records"`
	RejectedRecords      uint64 `json:"rejected_records"`
	SentRecords          uint64 `json:"sent_records"`
	SentBatches          uint64 `json:"sent_batches"`
	RetryWrites          uint64 `json:"retry_writes"`
	ConfirmedRecords     uint64 `json:"confirmed_records"`
	ExhaustedBatches     uint64 `json:"exhausted_batches"`
	AbandonedBatches     uint64 `json:"abandoned_batches"`
	DroppedQueuedRecords uint64 `json:"dropped_queued_records"`
}

func changedCounters(last, first Totals) Changes {
	return Changes{
		ConnectionsOpened: last.Opened - first.Opened, ConnectionsClosed: last.Closed - first.Closed,
		ConnectionsLost: last.Lost - first.Lost, AcceptedRecords: last.AcceptedRecords - first.AcceptedRecords,
		RejectedRecords: last.RejectedRecords - first.RejectedRecords, SentRecords: last.SentRecords - first.SentRecords,
		SentBatches: last.SentBatches - first.SentBatches, RetryWrites: last.RetryWrites - first.RetryWrites,
		ConfirmedRecords: last.ConfirmedRecords - first.ConfirmedRecords, ExhaustedBatches: last.ExhaustedBatches - first.ExhaustedBatches,
		AbandonedBatches:     last.AbandonedBatches - first.AbandonedBatches,
		DroppedQueuedRecords: last.DroppedQueuedRecords - first.DroppedQueuedRecords,
	}
}

func changedIO(last, first [laneCount]IOCounts) IOView {
	var out [laneCount]IOCounts
	for lane, counts := range last {
		was := first[lane]
		out[lane] = IOCounts{
			Calls: counts.Calls - was.Calls, Bytes: counts.Bytes - was.Bytes,
			Short: counts.Short - was.Short, Empty: counts.Empty - was.Empty,
			WouldBlock: counts.WouldBlock - was.WouldBlock, Interrupted: counts.Interrupted - was.Interrupted,
			Errors: counts.Errors - was.Errors,
		}
	}
	return ioView(out)
}

type WindowDistribution struct {
	Count    uint64 `json:"count"`
	P50Upper int64  `json:"p50_us_upper"`
	P99Upper int64  `json:"p99_us_upper"`
	MaxUpper int64  `json:"max_us_upper"`
}

func diffDistribution(last, first histogram) WindowDistribution {
	diff := histogram{count: last.count - first.count}
	if diff.count == 0 {
		return WindowDistribution{}
	}
	for index, count := range last.bins {
		diff.bins[index] = count - first.bins[index]
		if diff.bins[index] == 0 {
			continue
		}
		if index == len(cutoffs) {
			diff.max = last.max
		} else {
			diff.max = min(cutoffs[index], last.max)
		}
	}
	return WindowDistribution{
		Count: diff.count, P50Upper: diff.percentile(50), P99Upper: diff.percentile(99), MaxUpper: diff.max,
	}
}

type WindowLatency struct {
	BatchHead WindowDistribution `json:"batch_head"`
	Record    WindowDistribution `json:"record"`
	Scheduler WindowDistribution `json:"scheduler"`
	Ack       WindowDistribution `json:"ack"`
}

func changedLatency(last, first series) WindowLatency {
	return WindowLatency{
		diffDistribution(last.head, first.head), diffDistribution(last.record, first.record),
		diffDistribution(last.scheduler, first.scheduler), diffDistribution(last.ack, first.ack),
	}
}

type Interval struct {
	PID           int                 `json:"pid"`
	Session       uint64              `json:"session,omitempty"`
	From          time.Time           `json:"from"`
	Through       time.Time           `json:"through"`
	AfterEvent    uint64              `json:"after_event"`
	ThroughEvent  uint64              `json:"through_event"`
	BeganActive   bool                `json:"began_active"`
	EndedActive   bool                `json:"ended_active"`
	ActiveAtStart uint64              `json:"active_at_start"`
	ActiveAtEnd   uint64              `json:"active_at_end"`
	Counts        Changes             `json:"counts"`
	IO            IOView              `json:"io"`
	Latency       WindowLatency       `json:"latency"`
	Generations   []GenerationSamples `json:"generations,omitempty"`
}

func interval(pid int, session uint64, first, last checkpoint) Interval {
	return Interval{
		PID: pid, Session: session, From: first.at, Through: last.at,
		AfterEvent: first.event, ThroughEvent: last.event,
		BeganActive: first.active, EndedActive: last.active,
		ActiveAtStart: first.total.Active, ActiveAtEnd: last.total.Active,
		Counts:      changedCounters(last.total, first.total),
		IO:          changedIO(last.io, first.io),
		Latency:     changedLatency(last.latency, first.latency),
		Generations: changedGenerations(last.generations, first.generations),
	}
}
