package transport

import (
	"errors"
	"net"
	"os"
	"syscall"

	"flushmeter/internal/receipt"
	"flushmeter/internal/sample"
)

func (s *session) noteWriteFailure(message Message, lane sample.Lane, err error) {
	var detail *socketWriteError
	if !errors.As(err, &detail) {
		return
	}
	kind := "control_write_failure"
	if lane == sample.Data || lane == sample.Retry {
		kind = "frame_write_failure"
	}
	now := s.server.clock.Now()
	report := sample.Event{
		At: now, Kind: kind, Session: s.id, Stream: message.Stream, Batch: message.Batch,
		First: message.First, Last: message.Last, Generation: message.Generation, Attempt: message.Attempt,
		Records: len(message.Records), Reason: ioReason(err), WireBytes: detail.Sent,
	}
	s.server.collector.Journal.Append(report)
}

func ioReason(err error) string {
	var network net.Error
	switch {
	case errors.Is(err, syscall.EPIPE), errors.Is(err, syscall.ECONNRESET):
		return "peer_reset"
	case errors.Is(err, net.ErrClosed), errors.Is(err, os.ErrClosed):
		return "socket_closed"
	case errors.As(err, &network) && network.Timeout():
		return "socket_timeout"
	default:
		return "socket_error"
	}
}

func (s *session) noteReceiptReply(command Command, reply receipt.Reply) {
	switch reply.Outcome {
	case receipt.BadPosition, receipt.Unknown, receipt.Duplicate, receipt.Terminal, receipt.RetryQueued, receipt.Rejected:
		s.server.collector.Journal.Append(sample.Event{
			At: s.server.clock.Now(), Kind: "receipt_reply", Session: s.id,
			Batch: command.Batch, Last: command.Last, Reason: string(reply.Outcome),
		})
	}
}

func (s *session) noteProtocolFailure(problem *CommandError) {
	s.server.collector.Journal.Append(sample.Event{
		At: s.server.clock.Now(), Kind: "protocol_error", Session: s.id, Reason: problem.Code,
	})
}
