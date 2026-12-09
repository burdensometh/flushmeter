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
	Lane   Lane
	Asked  int
	Bytes  int
	Result IOResult
}

// WriteStats describes the kernel calls made to send one complete frame. Calls
// counts every syscall, including interrupted and would-block returns; Bytes is
// the number of bytes the kernel accepted, which may be partial when a write
// fails midway through a frame.
type WriteStats struct {
	Calls int `json:"calls"`
	Bytes int `json:"bytes"`
	Asked int `json:"asked,omitempty"`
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
