package transport

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"flushmeter/internal/aggregate"
	"flushmeter/internal/policy"
	"flushmeter/internal/receipt"
)

const ProtocolVersion = 1
const MaxRequestBytes = policy.MaxFrameBytes
const MaxLabelBytes = 48
const MaxPingBytes = 96

type Command struct {
	Op       string  `json:"op"`
	Version  int     `json:"version,omitempty"`
	Label    string  `json:"label,omitempty"`
	Stream   string  `json:"stream,omitempty"`
	Sequence uint64  `json:"seq,omitempty"`
	Payload  *string `json:"payload,omitempty"`
	Batch    uint64  `json:"batch,omitempty"`
	Last     uint64  `json:"last_seq,omitempty"`
	Token    string  `json:"token,omitempty"`
	// Rejection classification hints. The canonical spelling is the string
	// "reason"; the other carriers accept common client spellings and are
	// normalized by Command.rejectionDecision. All are optional so old
	// reason-less nacks keep their retry behavior.
	reasonHint any
	rejectHint any
	flagHint   any
	present    field
}

type CommandError struct {
	Code   string
	Detail string
	Fatal  bool
}

func (e *CommandError) Error() string {
	return e.Detail
}

func invalid(code, reason string) error {
	return &CommandError{Code: code, Detail: reason}
}

func (cmd Command) validate() error {
	fields := cmd.present
	var allowed field
	switch cmd.Op {
	case "hello":
		allowed = versionField | labelField
		if cmd.Version != ProtocolVersion {
			return invalid("version", "unsupported or missing protocol version")
		}
		if !policy.ValidName(cmd.Label) || len(cmd.Label) > MaxLabelBytes {
			return invalid("label", "hello requires a valid sender label")
		}
	case "pub":
		allowed = streamField | sequenceField | payloadField
		if !policy.ValidName(cmd.Stream) || cmd.Sequence == 0 || cmd.Payload == nil {
			return invalid("pub_fields", "pub requires a valid stream, positive seq, and string payload")
		}
	case "ack":
		allowed = batchField | lastField
		if cmd.Batch == 0 || cmd.Last == 0 {
			return invalid("ack_fields", "ack and nack require positive batch and last_seq")
		}
	case "nack", "reject", "permanent_reject", "permanent_nack":
		allowed = batchField | lastField | reasonField | rejectField | flagField
		if cmd.Batch == 0 || cmd.Last == 0 {
			return invalid("ack_fields", "ack and nack require positive batch and last_seq")
		}
	case "flush":
		allowed = streamField
		if cmd.Stream != "" && !policy.ValidName(cmd.Stream) {
			return invalid("stream", "invalid stream name")
		}
	case "ping":
		allowed = tokenField
		if len(cmd.Token) > MaxPingBytes {
			return invalid("ping_fields", "ping token exceeds its limit")
		}
	case "status":
		allowed = streamField | batchField | tokenField
		if cmd.Stream != "" && !policy.ValidName(cmd.Stream) {
			return invalid("status_fields", "status stream must be a valid name")
		}
		if len(cmd.Token) > MaxPingBytes || (fields&batchField != 0 && cmd.Batch == 0) {
			return invalid("status_fields", "invalid status token or batch")
		}
	case "close":
	default:
		return invalid("operation", "unknown operation")
	}
	if fields&^allowed != 0 {
		return invalid("command_fields", "unexpected fields for "+cmd.Op)
	}
	return nil
}

type field uint16

const (
	versionField field = 1 << iota
	labelField
	streamField
	sequenceField
	payloadField
	batchField
	lastField
	tokenField
	reasonField
	rejectField
	flagField
)

type lineReader struct {
	reader  *bufio.Reader
	scratch []byte
	limit   int
}

func newLineReader(reader io.Reader, limit int) *lineReader {
	return &lineReader{reader: bufio.NewReaderSize(reader, 8192), limit: limit}
}

func (l *lineReader) next() ([]byte, error) {
	l.scratch = l.scratch[:0]
	for {
		piece, err := l.reader.ReadSlice('\n')
		if len(piece) > l.limit-len(l.scratch) {
			return nil, &CommandError{Code: "frame_limit", Detail: "request line exceeds the frame limit", Fatal: true}
		}
		switch {
		case err == nil && len(l.scratch) == 0:
			return bytes.TrimSuffix(piece, []byte{'\n'}), nil
		case err == nil:
			l.scratch = append(l.scratch, piece...)
			return l.scratch[:len(l.scratch)-1], nil
		case errors.Is(err, bufio.ErrBufferFull):
			l.scratch = append(l.scratch, piece...)
		case errors.Is(err, io.EOF) && (len(piece) > 0 || len(l.scratch) > 0):
			return nil, &CommandError{Code: "truncated", Detail: "request ended before a newline", Fatal: true}
		default:
			return nil, err
		}
	}
}

func decodeCommand(line []byte) (Command, error) {
	if !utf8.Valid(line) {
		return Command{}, invalid("encoding", "request must be UTF-8")
	}
	if len(bytes.TrimSpace(line)) == 0 {
		return Command{}, invalid("empty", "request line is empty")
	}
	decoder := json.NewDecoder(bytes.NewReader(line))
	cmd, err := readObject(decoder)
	if err != nil {
		return Command{}, err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Command{}, invalid("json", "expected a single JSON command")
	}
	return cmd, cmd.validate()
}

func limited(detail string) string {
	const max = 240
	if len(detail) <= max {
		return detail
	}
	for len(detail) > max {
		_, size := utf8.DecodeLastRuneInString(detail)
		detail = detail[:len(detail)-size]
	}
	return strings.TrimSpace(detail)
}

type Message struct {
	Type           string             `json:"type"`
	Code           string             `json:"code,omitempty"`
	Detail         string             `json:"detail,omitempty"`
	Version        int                `json:"version,omitempty"`
	PID            int                `json:"pid,omitempty"`
	Session        uint64             `json:"session,omitempty"`
	Generation     uint64             `json:"generation,omitempty"`
	Token          string             `json:"token,omitempty"`
	Stream         string             `json:"stream,omitempty"`
	Batch          uint64             `json:"batch,omitempty"`
	First          uint64             `json:"first_seq,omitempty"`
	Last           uint64             `json:"last_seq,omitempty"`
	Expected       uint64             `json:"expected_seq,omitempty"`
	Attempt        int                `json:"attempt,omitempty"`
	Cause          aggregate.Cause    `json:"cause,omitempty"`
	Records        []aggregate.Record `json:"records,omitempty"`
	SealedBatches  int                `json:"sealed_batches,omitempty"`
	Queued         int                `json:"queued,omitempty"`
	InFlight       int                `json:"in_flight,omitempty"`
	Outcome        receipt.Outcome    `json:"outcome,omitempty"`
	State          receipt.State      `json:"state,omitempty"`
	Reason         string             `json:"reason,omitempty"`
	Rejection      string             `json:"rejection,omitempty"`
	RejectionClass string             `json:"rejection_class,omitempty"`
	Permanent      bool               `json:"permanent,omitempty"`
	Progress       *Progress          `json:"progress,omitempty"`
}

func frameMessage(attempt receipt.Attempt) Message {
	frame := attempt.Frame
	return Message{
		Type: "data", Stream: frame.Stream, Batch: frame.ID, Generation: frame.Selection.Generation,
		First: frame.First(), Last: frame.Last(), Attempt: attempt.Number, Cause: frame.Cause,
		Records: frame.Records,
	}
}

func encodeMessage(message Message) ([]byte, error) {
	packet, err := json.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", message.Type, err)
	}
	if len(packet)+1 > policy.MaxFrameBytes {
		return nil, fmt.Errorf("encoded %s frame exceeds %d bytes", message.Type, policy.MaxFrameBytes)
	}
	return append(packet, '\n'), nil
}
