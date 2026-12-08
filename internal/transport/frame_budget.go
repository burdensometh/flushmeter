package transport

import (
	"encoding/json"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
)

// frameWireBytes reports the exact number of bytes the data frame for frame
// occupies on the wire at the given attempt: the compact JSON packet produced
// by the same Message encoder used by write, plus the trailing newline. The
// count includes every envelope marker and field name, the per-record
// {"seq","payload"} markers, and the expanded form of quotes, backslashes,
// control characters and HTML-sensitive runes.
//
// The accumulator uses this as its packing yardstick so that the configured
// per-stream batch_bytes budget is enforced against real on-wire size rather
// than the logical payload estimate.
func frameWireBytes(frame aggregate.Frame, attempt int) int {
	packet, err := json.Marshal(frameMessage(receipt.Attempt{Frame: frame, Number: attempt}))
	if err != nil {
		// The data Message only carries strings, integers, a cause and
		// records whose Accepted timestamp is excluded from JSON; encoding
		// cannot fail. Returning the protocol hard limit keeps packing
		// conservative if that assumption ever changes.
		return policy.MaxFrameBytes
	}
	return len(packet) + 1
}
