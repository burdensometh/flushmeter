package sample

type Lane uint8

const (
	Read Lane = iota
	Control
	Data
	Retry
	laneCount
)

type IOResult uint8

const (
	OK IOResult = iota
	WouldBlock
	Interrupted
	Failed
)

type IOCall struct {
	Lane       Lane
	Asked      int
	Bytes      int
	Result     IOResult
	Generation uint64
}

type IOCounts struct {
	Calls       uint64 `json:"calls"`
	Bytes       uint64 `json:"bytes"`
	Short       uint64 `json:"short"`
	Empty       uint64 `json:"empty"`
	WouldBlock  uint64 `json:"would_block"`
	Interrupted uint64 `json:"interrupted"`
	Errors      uint64 `json:"errors"`
}

func (c *IOCounts) record(call IOCall) {
	c.Calls++
	if call.Bytes > 0 {
		c.Bytes += uint64(call.Bytes)
		if call.Bytes < call.Asked {
			c.Short++
		}
	}
	switch call.Result {
	case WouldBlock:
		c.WouldBlock++
	case Interrupted:
		c.Interrupted++
	case Failed:
		c.Errors++
	case OK:
		if call.Bytes == 0 {
			c.Empty++
		}
	}
}

type IOView struct {
	Read    IOCounts `json:"read"`
	Control IOCounts `json:"control"`
	Data    IOCounts `json:"data"`
	Retry   IOCounts `json:"retry"`
}

func ioView(counters [laneCount]IOCounts) IOView {
	return IOView{counters[Read], counters[Control], counters[Data], counters[Retry]}
}
