package transport

import (
	"errors"
	"fmt"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/receipt"
)

type Options struct {
	MaxConnections   int
	Inputs           int
	WorkBurst        int
	RequestBytes     int
	WriteChunk       int
	SocketSendBuffer int
	HandshakeTimeout time.Duration
	WriteTimeout     time.Duration
	DrainTimeout     time.Duration
	// HalfCloseDrainTimeout bounds the window in which an operator-armed
	// connection flushes accepted records after its peer half-closes its
	// write direction (FIN) while keeping the read direction open.
	HalfCloseDrainTimeout time.Duration
	Aggregate             aggregate.Limits
	Receipt               receipt.Limits
}

func DefaultOptions() Options {
	return Options{
		MaxConnections: 64, Inputs: 32, WorkBurst: 16, RequestBytes: MaxRequestBytes,
		HandshakeTimeout: 3 * time.Second, WriteTimeout: time.Second, DrainTimeout: 3 * time.Second,
		HalfCloseDrainTimeout: 3 * time.Second,
		Aggregate:             aggregate.DefaultLimits(), Receipt: receipt.DefaultLimits(),
	}
}

func (opts Options) Validate() error {
	bounds := []struct {
		name            string
		value, min, max int
	}{
		{"connections", opts.MaxConnections, 1, 512},
		{"input mailbox", opts.Inputs, 1, 256},
		{"work burst", opts.WorkBurst, 1, 128},
		{"request bytes", opts.RequestBytes, 1024, MaxRequestBytes},
		{"write chunk", opts.WriteChunk, 0, MaxRequestBytes},
		{"socket send buffer", opts.SocketSendBuffer, 0, MaxRequestBytes},
	}
	for _, bound := range bounds {
		if bound.value < bound.min || bound.value > bound.max {
			return fmt.Errorf("%s must be within %d–%d", bound.name, bound.min, bound.max)
		}
	}
	times := []struct {
		name    string
		timeout time.Duration
	}{
		{"handshake timeout", opts.HandshakeTimeout}, {"write timeout", opts.WriteTimeout},
		{"drain timeout", opts.DrainTimeout},
		{"half-close drain timeout", opts.HalfCloseDrainTimeout},
	}
	for _, subject := range times {
		if subject.timeout < 10*time.Millisecond || subject.timeout > time.Minute {
			return fmt.Errorf("%s must be within 10ms–1m", subject.name)
		}
	}
	if err := opts.Aggregate.Validate(); err != nil {
		return err
	}
	if err := opts.Receipt.Validate(); err != nil {
		return err
	}
	// Every legal ready frame must fit when the receipt ledger is empty.
	maxFrame := aggregate.MaxPayload + 32
	if opts.Aggregate.Bytes < maxFrame {
		maxFrame = opts.Aggregate.Bytes
	}
	if opts.Receipt.Bytes < min(opts.Aggregate.Bytes, max(maxFrame, 256*1024)) {
		return errors.New("in-flight byte limit cannot fit a legal ready frame")
	}
	return nil
}
