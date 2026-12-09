package transport_test

import (
	"time"

	"flushmeter/internal/policy"
	"flushmeter/internal/transport"
)

// fm20Config makes every published record seal its own batch so frame arrival
// is deterministic without advancing the manual clock.
func fm20Config() policy.Config {
	cfg := policy.DefaultConfig()
	cfg.Default.BatchRecords = 1
	cfg.Default.AckMS = 1000
	cfg.Default.MaxRetries = 2
	cfg.Default.WindowMS = 260
	cfg.Default.MaxAgeMS = 760
	return cfg
}

func fm20Options() transport.Options {
	opts := transport.DefaultOptions()
	opts.HandshakeTimeout = 5 * time.Second
	return opts
}
