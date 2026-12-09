package transport

import (
	"net/http"
	"time"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
)

type ProtocolLimits struct {
	Version         int `json:"version"`
	RequestBytes    int `json:"request_bytes"`
	ResponseBytes   int `json:"response_bytes"`
	PayloadBytes    int `json:"payload_bytes"`
	StreamNameBytes int `json:"stream_name_bytes"`
	LabelBytes      int `json:"label_bytes"`
	TokenBytes      int `json:"token_bytes"`
}

type RunLimits struct {
	Protocol             ProtocolLimits  `json:"protocol"`
	ConnectionLimit      int             `json:"connection_limit"`
	Connections          int             `json:"connections"`
	AvailableConnections int             `json:"available_connections"`
	Stopping             bool            `json:"stopping"`
	InputMailbox         int             `json:"input_mailbox"`
	WorkBurst            int             `json:"work_burst"`
	Aggregates           AggregateLimits `json:"aggregation"`
	Receipts             ReceiptLimits   `json:"receipt"`
	Transport            SocketLimits    `json:"transport"`
}

type AggregateLimits struct {
	Streams            int `json:"streams"`
	Records            int `json:"records"`
	Bytes              int `json:"bytes"`
	LargestPolicyBatch int `json:"largest_policy_batch"`
}

type ReceiptLimits struct {
	Batches int `json:"batches"`
	Bytes   int `json:"bytes"`
	History int `json:"history"`
}

type SocketLimits struct {
	HandshakeMS         int64 `json:"handshake_ms"`
	WriteMS             int64 `json:"write_ms"`
	DrainMS             int64 `json:"drain_ms"`
	HalfCloseDrainMS    int64 `json:"half_close_drain_ms"`
	WriteChunk          int   `json:"write_chunk"`
	RequestedSendBuffer int   `json:"requested_send_buffer"`
}

func (s *Server) limitsHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		policy.MethodError(w, "GET")
		return
	}
	s.mu.Lock()
	active, stopping := len(s.connections), s.stopping
	s.mu.Unlock()
	opts := s.options
	free := opts.MaxConnections - active
	if stopping {
		free = 0
	}
	policy.WriteJSON(w, http.StatusOK, RunLimits{
		Protocol: ProtocolLimits{
			Version: ProtocolVersion, RequestBytes: opts.RequestBytes, ResponseBytes: policy.MaxFrameBytes,
			PayloadBytes: aggregate.MaxPayload, StreamNameBytes: policy.MaxStreamName,
			LabelBytes: MaxLabelBytes, TokenBytes: MaxPingBytes,
		},
		ConnectionLimit: opts.MaxConnections, Connections: active, AvailableConnections: free, Stopping: stopping,
		InputMailbox: opts.Inputs, WorkBurst: opts.WorkBurst, Aggregates: aggregateLimits(opts.Aggregate),
		Receipts: receiptLimits(opts.Receipt), Transport: socketLimits(opts),
	})
}

func aggregateLimits(limits aggregate.Limits) AggregateLimits {
	return AggregateLimits{
		Streams: limits.Streams, Records: limits.Records, Bytes: limits.Bytes,
		LargestPolicyBatch: min(limits.Bytes, policy.MaxBatchBytes),
	}
}

func receiptLimits(limits receipt.Limits) ReceiptLimits {
	return ReceiptLimits{
		Batches: limits.InFlight, Bytes: limits.Bytes, History: limits.History,
	}
}

func socketLimits(opts Options) SocketLimits {
	return SocketLimits{
		HandshakeMS:         int64(opts.HandshakeTimeout / time.Millisecond),
		WriteMS:             int64(opts.WriteTimeout / time.Millisecond),
		DrainMS:             int64(opts.DrainTimeout / time.Millisecond),
		HalfCloseDrainMS:    int64(opts.HalfCloseDrainTimeout / time.Millisecond),
		WriteChunk:          opts.WriteChunk,
		RequestedSendBuffer: opts.SocketSendBuffer,
	}
}
