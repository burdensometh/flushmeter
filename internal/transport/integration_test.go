package transport_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
	"flushmeter/internal/sample"
	"flushmeter/internal/schedule"
	"flushmeter/internal/transport"
)

type rig struct {
	clock    *schedule.ManualClock
	store    *policy.Store
	samples  *sample.Collector
	listener *net.TCPListener
	server   *transport.Server
}

func start(t *testing.T, config policy.Config, opts transport.Options) *rig {
	t.Helper()
	clock := schedule.NewManualClock(time.Unix(1234, 0))
	store, err := policy.NewStore(config)
	if err != nil {
		t.Fatal(err)
	}
	collector := sample.New(os.Getpid(), clock.Now(), 128)
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	server, err := transport.NewServer(listener, opts, store, collector, clock, os.Getpid())
	if err != nil {
		listener.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Error("TCP server did not return")
		}
	})
	return &rig{clock, store, collector, listener, server}
}

type peer struct {
	t       *testing.T
	conn    net.Conn
	reader  *bufio.Reader
	session uint64
}

func (r *rig) dial(t *testing.T, label string) *peer {
	t.Helper()
	conn, err := net.DialTimeout("tcp", r.listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := &peer{t: t, conn: conn, reader: bufio.NewReader(conn)}
	client.send(map[string]any{"op": "hello", "version": 1, "label": label})
	welcome := client.read("welcome")
	if welcome.Session == 0 || welcome.PID != os.Getpid() {
		t.Fatalf("incorrect welcome: %+v", welcome)
	}
	client.session = welcome.Session
	return client
}

func (p *peer) send(value any) {
	p.t.Helper()
	if err := p.conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		p.t.Fatal(err)
	}
	if err := json.NewEncoder(p.conn).Encode(value); err != nil {
		p.t.Fatal(err)
	}
}

func (p *peer) pub(name string, seq uint64, payload string) {
	p.t.Helper()
	p.send(map[string]any{"op": "pub", "stream": name, "seq": seq, "payload": payload})
}

func (p *peer) answer(mode string, data transport.Message) transport.Message {
	p.t.Helper()
	p.send(map[string]any{"op": mode, "batch": data.Batch, "last_seq": data.Last})
	return p.read("receipt")
}

func (p *peer) read(want string) transport.Message {
	p.t.Helper()
	if err := p.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		p.t.Fatal(err)
	}
	line, err := p.reader.ReadBytes('\n')
	if err != nil {
		p.t.Fatalf("read %s: %v", want, err)
	}
	var message transport.Message
	if err := json.Unmarshal(line, &message); err != nil {
		p.t.Fatal(err)
	}
	if message.Type != want {
		p.t.Fatalf("expected %s, received %s", want, line)
	}
	return message
}

func (p *peer) barrier(token string) transport.Message {
	p.t.Helper()
	p.send(map[string]any{"op": "ping", "token": token})
	pong := p.read("pong")
	if pong.Token != token || pong.Session != p.session {
		p.t.Fatalf("barrier mismatch: %+v", pong)
	}
	return pong
}

func (r *rig) inspect(t *testing.T, session uint64) transport.RuntimeView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	view, err := r.server.Inspect(ctx, session, true)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func TestOpenDeadlineAndSameConnectionPolicy(t *testing.T) {
	cfg := policy.DefaultConfig()
	cfg.Default.WindowMS = 80
	cfg.Default.MaxAgeMS = 200
	r := start(t, cfg, transport.DefaultOptions())
	p := r.dial(t, "sensor")
	p.pub("quiet", 1, "first")
	p.barrier("input")
	clockStart := r.clock.Now()
	before := r.inspect(t, p.session)
	if before.Queue.OpenRecords != 1 || before.Deadlines.Next == nil || !before.Deadlines.Next.At.Equal(clockStart.Add(80*time.Millisecond)) {
		t.Fatalf("missing first deadline: %+v", before)
	}
	r.clock.Advance(79 * time.Millisecond)
	if r.inspect(t, p.session).Queue.OpenRecords != 1 {
		t.Fatal("deadline fired before 80 ms")
	}
	r.clock.Advance(time.Millisecond)
	first := p.read("data")
	if first.Stream != "quiet" || first.Generation != 1 || first.First != 1 || first.Records[0].Payload != "first" {
		t.Fatalf("unexpected frame: %+v", first)
	}
	if answer := p.answer("ack", first); answer.Outcome != receipt.Accepted {
		t.Fatalf("confirmation: %+v", answer)
	}
	cfg.Default.Mode = policy.Deadline
	cfg.Default.WindowMS = 25
	if current, changed, err := r.store.Update(1, cfg); err != nil || !changed || current.Generation != 2 {
		t.Fatalf("update: %v %v %v", current, changed, err)
	}
	p.pub("quiet", 2, "second")
	if pong := p.barrier("policy"); pong.Generation != 2 {
		t.Fatalf("policy not observed: %+v", pong)
	}
	r.clock.Advance(25 * time.Millisecond)
	data := p.read("data")
	if data.Generation != 2 || data.First != 2 || data.Last != 2 {
		t.Fatalf("new batch: %+v", data)
	}
	p.answer("ack", data)
	runtime := r.inspect(t, p.session)
	if runtime.Receipt.Active != 0 || runtime.Queue.Records() != 0 || runtime.Socket == nil {
		t.Fatalf("session runtime: %+v", runtime)
	}
	rep, found := r.samples.Report(r.clock.Now(), p.session, "quiet", true)
	if !found || rep.Totals.ConfirmedRecords != 2 || rep.Stream.BatchHead.Samples != 2 || rep.IO.Data.Calls < 2 {
		t.Fatalf("samples: %+v", rep)
	}
}

func TestRetryKeepsFrameAndOtherStreamProgresses(t *testing.T) {
	config := policy.DefaultConfig()
	config.Default.BatchRecords = 1
	config.Default.AckMS = 30
	config.Default.MaxRetries = 1
	r := start(t, config, transport.DefaultOptions())
	p := r.dial(t, "relay")
	p.pub("slow", 1, "s1")
	initial := p.read("data")
	p.pub("slow", 2, "s2")
	p.pub("fast", 1, "f1")
	fast := p.read("data")
	if fast.Stream != "fast" {
		t.Fatalf("slow prefix overtaken: %+v", fast)
	}
	p.answer("ack", fast)
	r.clock.Advance(30 * time.Millisecond)
	retry := p.read("data")
	if retry.Batch != initial.Batch || retry.Stream != "slow" || retry.Attempt != 2 || retry.Records[0].Payload != "s1" {
		t.Fatalf("wrong retry: %+v", retry)
	}
	if answer := p.answer("ack", retry); answer.Outcome != receipt.Accepted {
		t.Fatalf("confirmation: %+v", answer)
	}
	last := p.read("data")
	if last.Batch == retry.Batch || last.First != 2 || last.Stream != "slow" {
		t.Fatalf("wrong slow suffix: %+v", last)
	}
	p.answer("ack", last)
	if answer := p.answer("ack", retry); answer.Outcome != receipt.Duplicate {
		t.Fatalf("duplicate not classified: %+v", answer)
	}
	timeline, ok := r.samples.Journal.BatchTimeline(p.session, initial.Batch)
	if !ok || !timeline.FirstSendRetained || !timeline.TerminalRetained || len(timeline.Events) != 4 {
		t.Fatalf("timeline should show first, retry, final and duplicate: %+v", timeline)
	}
}

func TestQueueRefusalDoesNotConsumeSequence(t *testing.T) {
	opts := transport.DefaultOptions()
	opts.Aggregate.Records = 2
	r := start(t, policy.DefaultConfig(), opts)
	p := r.dial(t, "bounded")
	p.pub("counter", 1, "a")
	p.pub("counter", 2, "b")
	p.pub("counter", 3, "c")
	refusal := p.read("error")
	if refusal.Code != "queue_full" || refusal.Expected != 3 {
		t.Fatalf("refusal changed sequence: %+v", refusal)
	}
	p.send(map[string]any{"op": "flush", "stream": "counter"})
	if flush := p.read("flushed"); flush.SealedBatches != 1 {
		t.Fatalf("flush result: %+v", flush)
	}
	first := p.read("data")
	if first.First != 1 || first.Last != 2 {
		t.Fatalf("missing prefix: %+v", first)
	}
	p.answer("ack", first)
	p.pub("counter", 3, "c")
	p.send(map[string]any{"op": "close"})
	p.read("draining")
	last := p.read("data")
	if last.First != 3 || last.Last != 3 || last.Cause != "drain" {
		t.Fatalf("drain frame: %+v", last)
	}
	p.answer("ack", last)
	if goodbye := p.read("bye"); goodbye.Code != "drained" {
		t.Fatalf("did not drain: %+v", goodbye)
	}
}

func TestInvalidCommandResynchronizesAndRecordsRealIO(t *testing.T) {
	opts := transport.DefaultOptions()
	opts.WriteChunk = 32
	config := policy.DefaultConfig()
	config.Default.BatchRecords = 1
	r := start(t, config, opts)
	p := r.dial(t, "framing")
	if _, err := fmt.Fprintln(p.conn, `{"op":"ping","op":"close"}`); err != nil {
		t.Fatal(err)
	}
	if err := p.read("error"); err.Code != "command_fields" {
		t.Fatalf("duplicate field: %+v", err)
	}
	p.pub("good", 1, "payload")
	data := p.read("data")
	p.answer("ack", data)
	view, ok := r.samples.Report(r.clock.Now(), p.session, "", false)
	if !ok || view.IO.Data.Calls < 2 || view.IO.Data.Bytes == 0 || view.IO.Control.Calls == 0 || view.Totals.Lost != 0 {
		t.Fatalf("I/O accounting: %+v", view)
	}
	p.barrier("still-online")
}

func TestBatchEvidenceSeparatesInitialRetryAndReplyWrites(t *testing.T) {
	opts := transport.DefaultOptions()
	opts.WriteChunk = 24
	config := policy.DefaultConfig()
	config.Default.BatchRecords = 1
	config.Default.AckMS = 30
	config.Default.MaxRetries = 1
	r := start(t, config, opts)
	p := r.dial(t, "metered")
	p.pub("slow", 1, "s1")
	initial := p.read("data")
	// Barrier so the retry deadline is armed before the clock advances.
	p.barrier("armed")
	r.clock.Advance(30 * time.Millisecond)
	retry := p.read("data")
	if retry.Batch != initial.Batch || retry.Attempt != 2 {
		t.Fatalf("expected the retry: %+v", retry)
	}
	if answer := p.answer("ack", retry); answer.Outcome != receipt.Accepted {
		t.Fatalf("confirmation: %+v", answer)
	}
	evidence, ok := r.samples.BatchTimeline(p.session, initial.Batch)
	if !ok {
		t.Fatal("batch evidence was not retained")
	}
	if len(evidence.Attempts) != 2 {
		t.Fatalf("expected initial and retry attempts: %+v", evidence.Attempts)
	}
	first, second := evidence.Attempts[0], evidence.Attempts[1]
	if !first.Complete || !second.Complete || first.Attempt != 1 || second.Attempt != 2 {
		t.Fatalf("attempts: %+v", evidence.Attempts)
	}
	if first.Calls < 2 || second.Calls < 2 {
		t.Fatalf("chunked writes should cost several calls: %+v", evidence.Attempts)
	}
	if evidence.InitialWrites.Bytes != first.Bytes || evidence.RetryWrites.Bytes != second.Bytes {
		t.Fatalf("per-attempt bytes: %+v", evidence)
	}
	if evidence.Writes.Calls != first.Calls+second.Calls || evidence.Writes.Bytes != first.Bytes+second.Bytes {
		t.Fatalf("frame write totals: %+v", evidence)
	}
	if evidence.Reply == nil || evidence.Reply.Calls == 0 || evidence.Reply.Bytes == 0 {
		t.Fatalf("receipt reply should be accounted separately: %+v", evidence)
	}
	if evidence.State != string(receipt.Confirmed) || evidence.Ended == nil {
		t.Fatalf("terminal state: %+v", evidence)
	}
}

func TestPartialWriteKeepsBytesThatReachedPeer(t *testing.T) {
	opts := transport.DefaultOptions()
	opts.WriteChunk = 4096
	opts.SocketSendBuffer = 4096
	opts.WriteTimeout = 20 * time.Millisecond
	config := policy.DefaultConfig()
	config.Default.BatchRecords = 1
	config.Default.BatchBytes = policy.MaxBatchBytes
	r := start(t, config, opts)
	victim := r.dial(t, "victim")
	if err := victim.conn.(*net.TCPConn).SetReadBuffer(1024); err != nil {
		t.Fatal(err)
	}
	// Publish a frame far larger than the socket window, then stop reading so
	// the server cannot finish the write before its deadline. The kernel
	// accepts only a prefix of the frame.
	victim.send(map[string]any{"op": "pub", "stream": "cut", "seq": 1, "payload": strings.Repeat("x", 96*1024)})
	var timeline sample.BatchTimeline
	var ok bool
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if timeline, ok = r.samples.BatchTimeline(victim.session, 1); ok && len(timeline.Attempts) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !ok || len(timeline.Attempts) != 1 {
		t.Fatalf("failed attempt was not recorded: %+v", timeline)
	}
	attempt := timeline.Attempts[0]
	if attempt.Attempt != 1 || attempt.Complete || attempt.Calls == 0 {
		t.Fatalf("expected an incomplete attempt: %+v", attempt)
	}
	if attempt.Bytes <= 0 || attempt.Bytes >= attempt.Asked {
		t.Fatalf("partial write should report delivered bytes below the frame size: %+v", attempt)
	}
	if timeline.FailureWrites.Calls != attempt.Calls || timeline.FailureWrites.Bytes != attempt.Bytes {
		t.Fatalf("failure totals: %+v", timeline)
	}
	if timeline.Writes.Bytes != attempt.Bytes {
		t.Fatalf("frame totals: %+v", timeline)
	}
	if timeline.State != string(receipt.WriteFailed) {
		t.Fatalf("unexpected terminal state: %+v", timeline)
	}
}
