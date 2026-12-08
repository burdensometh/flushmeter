package aggregate

import (
	"encoding/json"

	"flushmeter/internal/policy"
)

// WireSizer reports the exact number of bytes a data frame occupies on the
// wire for the prospective frame and attempt number. The count covers the
// compact JSON envelope (all structural markers, field names and escaping
// expansions of quotes, backslashes and control characters) together with the
// trailing newline. The transport installs the sizer built from the same
// Message encoder that produces the bytes actually written to the socket.
type WireSizer func(frame Frame, attempt int) int

// wireSizeJSON is the built-in sizer used when an Accumulator is constructed
// without transport wiring. It marshals the same data-frame fields as the
// transport Message, so its length is identical to the on-wire frame even
// though map key ordering differs from struct field ordering (order does not
// change the byte count).
func wireSizeJSON(frame Frame, attempt int) int {
	envelope := map[string]any{
		"type":       "data",
		"generation": frame.Selection.Generation,
		"stream":     frame.Stream,
		"batch":      frame.ID,
		"first_seq":  frame.First(),
		"last_seq":   frame.Last(),
		"attempt":    attempt,
		"cause":      string(frame.Cause),
		"records":    frame.Records,
	}
	packet, err := json.Marshal(envelope)
	if err != nil {
		// The frame only contains JSON-safe scalars and strings; this is
		// unreachable for a well-formed Frame. Fall back to a generous bound
		// so packing stays conservative rather than emitting an oversize frame.
		return MaxPayload*6 + 512
	}
	return len(packet) + 1
}

// wireUpperBound returns a safe upper bound on every concrete transmission of
// the frame that will carry records in batch. Identity fields whose final
// value is chosen after packing (the sealing cause and the retry attempt
// digit width) are sized at their largest legal values for the captured
// profile. Because the sizer encodes the real frame shape, the bound counts
// escaping expansion, envelope markers and the newline exactly.
func (a *Accumulator) wireUpperBound(batch *openBatch, name string, records []Record) int {
	sizer := a.wireSize
	if sizer == nil {
		sizer = wireSizeJSON
	}
	return sizer(Frame{
		ID:        batch.id,
		Stream:    name,
		Records:   records,
		Selection: batch.selection,
		Cause:     CauseDeadline, // longest sealing-cause token
	}, batch.selection.Profile.MaxRetries+1) // largest attempt that can be sent
}

// loneRecordWireBound sizes the frame that would carry one new record in a
// freshly opened batch resolved with selection. nextID is the batch id the
// new batch will receive.
func (a *Accumulator) loneRecordWireBound(name string, selection policy.Selection, record Record, nextID uint64) int {
	sizer := a.wireSize
	if sizer == nil {
		sizer = wireSizeJSON
	}
	return sizer(Frame{
		ID:        nextID,
		Stream:    name,
		Records:   []Record{record},
		Selection: selection,
		Cause:     CauseDeadline,
	}, selection.Profile.MaxRetries+1)
}
