package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"time"

	"flushmeter/internal/transport"
)

type commandOptions struct {
	Data         string
	Control      string
	Config       string
	EventHistory int
	Shutdown     time.Duration
	Transport    transport.Options
	Help         bool
}

func parse(args []string, output io.Writer) (commandOptions, error) {
	opts := commandOptions{Transport: transport.DefaultOptions()}
	set := flag.NewFlagSet("flushmeter", flag.ContinueOnError)
	set.SetOutput(output)
	set.Usage = func() {
		fmt.Fprintln(output, "Usage: flushmeter [flags]")
		fmt.Fprintln(output, "The TCP data plane and HTTP control plane listen on loopback.")
		set.PrintDefaults()
	}
	set.StringVar(&opts.Data, "data", "127.0.0.1:7230", "TCP telemetry listener")
	set.StringVar(&opts.Control, "control", "127.0.0.1:7231", "HTTP control and observation listener")
	set.StringVar(&opts.Config, "config", "", "startup policy JSON")
	set.IntVar(&opts.EventHistory, "event-history", 4096, "number of recent lifecycle events to retain")
	set.DurationVar(&opts.Shutdown, "shutdown-timeout", 4*time.Second, "shutdown deadline")
	transportFlags(set, &opts.Transport)
	if err := set.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			opts.Help = true
			return opts, nil
		}
		return commandOptions{}, err
	}
	if set.NArg() != 0 {
		set.Usage()
		return commandOptions{}, errors.New("unexpected positional arguments")
	}
	if err := opts.validate(); err != nil {
		return commandOptions{}, err
	}
	return opts, nil
}

func transportFlags(set *flag.FlagSet, opts *transport.Options) {
	set.IntVar(&opts.MaxConnections, "connection-limit", opts.MaxConnections, "maximum active TCP connections")
	set.IntVar(&opts.Inputs, "input-limit", opts.Inputs, "per-session input mailbox depth")
	set.IntVar(&opts.WorkBurst, "work-burst", opts.WorkBurst, "operations before servicing session input again")
	set.IntVar(&opts.RequestBytes, "request-limit", opts.RequestBytes, "maximum request line bytes")
	set.IntVar(&opts.WriteChunk, "write-chunk", opts.WriteChunk, "cap an individual write syscall in bytes; zero uses a full frame")
	set.IntVar(&opts.SocketSendBuffer, "send-buffer", opts.SocketSendBuffer, "requested TCP send buffer; zero uses the kernel default")
	set.DurationVar(&opts.HandshakeTimeout, "hello-timeout", opts.HandshakeTimeout, "time allowed for the first valid hello")
	set.DurationVar(&opts.WriteTimeout, "write-timeout", opts.WriteTimeout, "deadline for each complete outbound frame")
	set.DurationVar(&opts.DrainTimeout, "drain-timeout", opts.DrainTimeout, "time allowed for a session close command to drain")
	set.DurationVar(&opts.HalfCloseDrainTimeout, "half-close-drain-timeout", opts.HalfCloseDrainTimeout, "time allowed for an armed connection to flush accepted records after the peer half-closes its write direction")
	set.DurationVar(&opts.HalfCloseDrainTimeout, "halfclose-drain-timeout", opts.HalfCloseDrainTimeout, "alias for -half-close-drain-timeout")
	set.DurationVar(&opts.HalfCloseDrainTimeout, "hc-drain-timeout", opts.HalfCloseDrainTimeout, "alias for -half-close-drain-timeout")
	set.IntVar(&opts.Aggregate.Streams, "stream-limit", opts.Aggregate.Streams, "maximum distinct stream names per session")
	set.IntVar(&opts.Aggregate.Records, "queue-records", opts.Aggregate.Records, "maximum unclaimed records per session")
	set.IntVar(&opts.Aggregate.Bytes, "queue-bytes", opts.Aggregate.Bytes, "maximum logical bytes in unclaimed records per session")
	set.IntVar(&opts.Receipt.InFlight, "receipt-limit", opts.Receipt.InFlight, "maximum concurrent batches awaiting a receipt per session")
	set.IntVar(&opts.Receipt.Bytes, "receipt-bytes", opts.Receipt.Bytes, "maximum logical bytes held for retransmission per session")
	set.IntVar(&opts.Receipt.History, "receipt-history", opts.Receipt.History, "terminal batches remembered for duplicate receipts")
}

func (opts commandOptions) validate() error {
	for _, address := range []struct{ field, value string }{{"data", opts.Data}, {"control", opts.Control}} {
		target, err := netip.ParseAddrPort(address.value)
		if err != nil || !target.Addr().IsLoopback() {
			return fmt.Errorf("-%s requires a numeric loopback address and port", address.field)
		}
	}
	if opts.EventHistory < 1 || opts.EventHistory > 65536 {
		return errors.New("-event-history must be within 1–65536")
	}
	if opts.Shutdown < 100*time.Millisecond || opts.Shutdown > time.Minute {
		return errors.New("-shutdown-timeout must be within 100ms–1m")
	}
	return opts.Transport.Validate()
}
