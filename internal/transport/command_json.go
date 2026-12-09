package transport

import (
	"bytes"
	"encoding/json"
	"errors"
)

const opField field = 1 << 12

func readObject(decoder *json.Decoder) (Command, error) {
	var cmd Command
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return cmd, invalid("json", "request must be a JSON object")
	}
	for decoder.More() {
		member, err := decoder.Token()
		if err != nil {
			return cmd, invalid("json", limited(err.Error()))
		}
		name, ok := member.(string)
		if !ok {
			return cmd, invalid("json", "expected a field name")
		}
		mask, dest := memberTarget(&cmd, name)
		switch {
		case mask == 0:
			return cmd, invalid("command_fields", "unknown field "+limited(name))
		case cmd.present&mask != 0:
			return cmd, invalid("command_fields", "duplicate field "+limited(name))
		}
		if err := readMember(decoder, dest); err != nil {
			return cmd, invalid("json", limited(name+": "+err.Error()))
		}
		cmd.present |= mask
	}
	token, err = decoder.Token()
	if err != nil || token != json.Delim('}') {
		return cmd, invalid("json", "request object did not close")
	}
	cmd.present &^= opField
	return cmd, nil
}

func memberTarget(cmd *Command, name string) (field, any) {
	switch name {
	case "op":
		return opField, &cmd.Op
	case "version":
		return versionField, &cmd.Version
	case "label":
		return labelField, &cmd.Label
	case "stream":
		return streamField, &cmd.Stream
	case "seq":
		return sequenceField, &cmd.Sequence
	case "payload":
		return payloadField, &cmd.Payload
	case "batch":
		return batchField, &cmd.Batch
	case "last_seq":
		return lastField, &cmd.Last
	case "token":
		return tokenField, &cmd.Token
	case "reason", "kind", "class", "classification", "category", "type",
		"rejection", "rejection_reason", "reject_reason":
		return reasonField, &cmd.reasonHint
	case "reject":
		return rejectField, &cmd.rejectHint
	case "permanent", "fatal", "terminal", "hard", "definitive":
		return flagField, &cmd.flagHint
	default:
		return 0, nil
	}
}

func readMember(decoder *json.Decoder, dest any) error {
	var value json.RawMessage
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	if bytes.Equal(value, []byte("null")) {
		return errors.New("null is not a valid command value")
	}
	return json.Unmarshal(value, dest)
}
