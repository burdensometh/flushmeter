package receipt

type Lookup struct {
	Batch    uint64   `json:"batch"`
	Known    bool     `json:"known"`
	Pending  *Pending `json:"pending,omitempty"`
	Terminal *Result  `json:"terminal,omitempty"`
}

func (l *Ledger) Find(id uint64) Lookup {
	if delivery := l.active[id]; delivery != nil {
		return Lookup{Batch: id, Known: true, Pending: pendingReport(delivery)}
	}
	if result := l.history.get(id); result != nil {
		copyOfResult := *result
		return Lookup{Batch: id, Known: true, Terminal: &copyOfResult}
	}
	return Lookup{Batch: id}
}

func (l *Ledger) Stream(name string) *Pending {
	if id := l.streams[name]; id != 0 {
		return pendingReport(l.active[id])
	}
	return nil
}

func pendingReport(delivery *Delivery) *Pending {
	frame := delivery.Frame
	return &Pending{
		Batch: frame.ID, Stream: frame.Stream, First: frame.First(), Last: frame.Last(),
		Attempts: delivery.Attempts, Generation: frame.Selection.Generation,
		Due: delivery.Due, FirstWrite: delivery.FirstWrite,
	}
}
