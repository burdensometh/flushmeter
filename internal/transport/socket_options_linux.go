//go:build linux

package transport

import (
	"errors"
	"fmt"
	"syscall"
)

type SocketView struct {
	ReceiveBuffer   int  `json:"receive_buffer"`
	SendBuffer      int  `json:"send_buffer"`
	NoDelay         bool `json:"no_delay"`
	KeepAlive       bool `json:"keep_alive"`
	ReceiveLowWater int  `json:"receive_low_water"`
	MSS             int  `json:"max_segment_size"`
}

func (s *socket) status() (SocketView, error) {
	var view SocketView
	var readErr error
	if err := s.raw.Control(func(fd uintptr) {
		view, readErr = readOptions(int(fd))
	}); err != nil {
		return SocketView{}, err
	}
	return view, readErr
}

func readOptions(fd int) (SocketView, error) {
	var (
		view               SocketView
		noDelay, keepAlive int
	)
	opts := []struct {
		layer, option int
		dest          *int
		label         string
	}{
		{syscall.SOL_SOCKET, syscall.SO_RCVBUF, &view.ReceiveBuffer, "receive buffer"},
		{syscall.SOL_SOCKET, syscall.SO_SNDBUF, &view.SendBuffer, "send buffer"},
		{syscall.IPPROTO_TCP, syscall.TCP_NODELAY, &noDelay, "TCP no delay"},
		{syscall.SOL_SOCKET, syscall.SO_KEEPALIVE, &keepAlive, "keep alive"},
		{syscall.SOL_SOCKET, syscall.SO_RCVLOWAT, &view.ReceiveLowWater, "receive low water"},
		{syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, &view.MSS, "MSS"},
	}
	var faults error
	for _, opt := range opts {
		count, err := syscall.GetsockoptInt(fd, opt.layer, opt.option)
		if err != nil {
			faults = errors.Join(faults, fmt.Errorf("%s: %w", opt.label, err))
			continue
		}
		*opt.dest = count
	}
	view.NoDelay = noDelay != 0
	view.KeepAlive = keepAlive != 0
	return view, faults
}
