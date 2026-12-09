//go:build linux

package transport

import (
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"

	"flushmeter/internal/sample"
)

type socket struct {
	conn     *net.TCPConn
	raw      syscall.RawConn
	log      func(sample.IOCall)
	timeout  time.Duration
	maxChunk int
}

func newSocket(conn *net.TCPConn, timeout time.Duration, maxChunk int, log func(sample.IOCall)) (*socket, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, err
	}
	return &socket{conn: conn, raw: raw, timeout: timeout, maxChunk: maxChunk, log: log}, nil
}

func (s *socket) Read(data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	var n int
	var readErr error
	err := s.raw.Read(func(fd uintptr) bool {
		for {
			n, readErr = syscall.Read(int(fd), data)
			s.record(sample.Read, len(data), n, readErr)
			switch {
			case readErr == syscall.EINTR:
				continue
			case blocked(readErr):
				return false
			default:
				return true
			}
		}
	})
	if err != nil {
		return 0, err
	}
	if readErr != nil {
		return 0, readErr
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

type socketWriteError struct {
	Sent  int
	Cause error
}

func (err *socketWriteError) Error() string {
	return fmt.Sprintf("socket write after %d bytes: %s", err.Sent, err.Cause)
}

func (err *socketWriteError) Unwrap() error {
	return err.Cause
}

// send writes one complete frame. It returns the accepted bytes and the number
// of kernel calls even when the write fails partway through the frame, so the
// caller can account for bytes that reached the peer before the connection was
// lost.
func (s *socket) send(packet []byte, lane sample.Lane) (sample.WriteStats, error) {
	stats := sample.WriteStats{Asked: len(packet)}
	if err := s.conn.SetWriteDeadline(time.Now().Add(s.timeout)); err != nil {
		return stats, &socketWriteError{Cause: err}
	}
	position := 0
	for position < len(packet) {
		chunk := packet[position:]
		if s.maxChunk > 0 && len(chunk) > s.maxChunk {
			chunk = chunk[:s.maxChunk]
		}
		n, err := s.sendChunk(chunk, lane, &stats)
		if n < 0 || n > len(chunk) {
			stats.Bytes = position
			return stats, &socketWriteError{Sent: position, Cause: io.ErrShortWrite}
		}
		delivered := position + n
		if err != nil {
			stats.Bytes = delivered
			return stats, &socketWriteError{Sent: delivered, Cause: err}
		}
		if n == 0 {
			stats.Bytes = position
			return stats, &socketWriteError{Sent: position, Cause: io.ErrShortWrite}
		}
		position = delivered
	}
	stats.Bytes = position
	return stats, nil
}

func (s *socket) sendChunk(data []byte, lane sample.Lane, stats *sample.WriteStats) (int, error) {
	var n int
	var writeErr error
	err := s.raw.Write(func(fd uintptr) bool {
		for {
			n, writeErr = syscall.SendmsgN(int(fd), data, nil, nil, syscall.MSG_NOSIGNAL)
			stats.Calls++
			s.record(lane, len(data), n, writeErr)
			switch {
			case writeErr == syscall.EINTR:
				continue
			case blocked(writeErr):
				return false
			default:
				return true
			}
		}
	})
	if err != nil {
		return 0, err
	}
	return n, writeErr
}

func (s *socket) record(lane sample.Lane, asked, actual int, err error) {
	result := sample.OK
	switch {
	case err == nil:
	case errors.Is(err, syscall.EINTR):
		result = sample.Interrupted
	case blocked(err):
		result = sample.WouldBlock
	default:
		result = sample.Failed
	}
	s.log(sample.IOCall{Lane: lane, Asked: asked, Bytes: actual, Result: result})
}

func blocked(err error) bool {
	return errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK)
}
