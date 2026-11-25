package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"flushmeter/internal/policy"
	"flushmeter/internal/sample"
	"flushmeter/internal/schedule"
	"flushmeter/internal/transport"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	logger := log.New(os.Stderr, "flushmeter: ", log.LstdFlags)
	if err := entry(ctx, os.Args[1:], os.Stdout, os.Stderr, logger); err != nil {
		logger.Print(err)
		os.Exit(1)
	}
}

func entry(ctx context.Context, args []string, stdout, stderr io.Writer, logger *log.Logger) error {
	options, err := parse(args, stderr)
	if err != nil || options.Help {
		return err
	}
	config, err := policy.Load(options.Config)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	store, err := policy.NewStore(config)
	if err != nil {
		return fmt.Errorf("prepare policy: %w", err)
	}
	clock := schedule.SystemClock{}
	pid := os.Getpid()
	started := clock.Now()
	collector := sample.New(pid, started, options.EventHistory)

	data, err := openTCP(options.Data)
	if err != nil {
		return fmt.Errorf("listen for data: %w", err)
	}
	defer data.Close()
	control, err := openTCP(options.Control)
	if err != nil {
		return fmt.Errorf("listen for local control: %w", err)
	}
	defer control.Close()
	server, err := transport.NewServer(data, options.Transport, store, collector, clock, pid)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	policy.RegisterHTTP(mux, store, func(snapshot policy.Snapshot) {
		collector.Commit(snapshot.Generation, clock.Now())
	})
	sample.RegisterHTTP(mux, collector, clock.Now)
	sample.RegisterWindows(mux, collector, clock.Now)
	server.RegisterHTTP(mux)
	httpServer := &http.Server{
		Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192,
		ErrorLog: logger,
	}
	type notice struct {
		PID      int       `json:"pid"`
		Data     string    `json:"data"`
		Control  string    `json:"control"`
		Started  time.Time `json:"started"`
		Protocol int       `json:"protocol"`
	}
	if err := json.NewEncoder(stdout).Encode(notice{pid, data.Addr().String(), control.Addr().String(), started, transport.ProtocolVersion}); err != nil {
		return fmt.Errorf("announce startup: %w", err)
	}
	return supervise(ctx, server, httpServer, control, options.Shutdown)
}

func openTCP(address string) (*net.TCPListener, error) {
	target, err := net.ResolveTCPAddr("tcp", address)
	if err != nil {
		return nil, err
	}
	if !target.IP.IsLoopback() {
		return nil, errors.New("listener must bind to a loopback address")
	}
	return net.ListenTCP("tcp", target)
}

type ended struct {
	service string
	err     error
}

func supervise(ctx context.Context, data *transport.Server, control *http.Server, listener net.Listener, timeout time.Duration) error {
	result := make(chan ended, 2)
	go func() { result <- ended{"data", data.Serve()} }()
	go func() { result <- ended{"control", control.Serve(listener)} }()
	var cause error
	count := 0
	select {
	case <-ctx.Done():
	case done := <-result:
		count++
		cause = listenerError(done)
	}
	shutdown, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	controlDone := make(chan error, 1)
	go func() { controlDone <- control.Shutdown(shutdown) }()
	dataErr := data.Shutdown(shutdown)
	controlErr := <-controlDone
	if controlErr != nil {
		control.Close()
	}
	for count < 2 {
		select {
		case done := <-result:
			cause = errors.Join(cause, listenerError(done))
			count++
		case <-shutdown.Done():
			return errors.Join(cause, dataErr, controlErr, shutdown.Err())
		}
	}
	return errors.Join(cause, dataErr, controlErr)
}

func listenerError(done ended) error {
	if done.err == nil || errors.Is(done.err, http.ErrServerClosed) {
		return nil
	}
	return fmt.Errorf("%s listener: %w", done.service, done.err)
}
