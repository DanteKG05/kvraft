package store

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// This file holds the encoding of the commands the store applies. The
// format is described in the package documentation and DECISIONS.md D013.

// ErrMalformedCommand is returned by DecodeCommand for bytes that are not
// exactly one well-formed command.
var ErrMalformedCommand = errors.New("store: malformed command")

// Op is the operation a Command performs. Its value is the first byte of an
// encoded command.
type Op uint8

const (
	// OpPut sets Key to Value.
	OpPut Op = 1
	// OpDelete removes Key.
	OpDelete Op = 2
)

// String returns "put", "delete", or "Op(n)" for an unknown value.
func (o Op) String() string {
	switch o {
	case OpPut:
		return "put"
	case OpDelete:
		return "delete"
	default:
		return fmt.Sprintf("Op(%d)", uint8(o))
	}
}

// Command is a decoded store command.
type Command struct {
	// Op is the operation.
	Op Op
	// Key is the key the operation acts on.
	Key string
	// Value is the new value for OpPut, and always "" for OpDelete.
	Value string
}

// EncodePut returns the encoding of a command that sets key to value.
func EncodePut(key, value string) []byte {
	b := make([]byte, 0, 1+2*binary.MaxVarintLen64+len(key)+len(value))
	b = append(b, byte(OpPut))
	b = appendString(b, key)
	return appendString(b, value)
}

// EncodeDelete returns the encoding of a command that removes key.
func EncodeDelete(key string) []byte {
	b := make([]byte, 0, 1+binary.MaxVarintLen64+len(key))
	b = append(b, byte(OpDelete))
	return appendString(b, key)
}

// appendString appends s to b as a uvarint length followed by its bytes.
func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// DecodeCommand decodes a command produced by EncodePut or EncodeDelete.
// It returns an error wrapping ErrMalformedCommand if b is empty, has an
// unknown op, a truncated or oversized length, or bytes left over after the
// command. The returned strings are copies, so b is not retained.
func DecodeCommand(b []byte) (Command, error) {
	if len(b) == 0 {
		return Command{}, fmt.Errorf("%w: empty", ErrMalformedCommand)
	}
	c := Command{Op: Op(b[0])}
	rest := b[1:]
	var err error
	switch c.Op {
	case OpPut:
		if c.Key, rest, err = readString(rest); err != nil {
			return Command{}, fmt.Errorf("%w: put key: %v", ErrMalformedCommand, err)
		}
		if c.Value, rest, err = readString(rest); err != nil {
			return Command{}, fmt.Errorf("%w: put value: %v", ErrMalformedCommand, err)
		}
	case OpDelete:
		if c.Key, rest, err = readString(rest); err != nil {
			return Command{}, fmt.Errorf("%w: delete key: %v", ErrMalformedCommand, err)
		}
	default:
		return Command{}, fmt.Errorf("%w: unknown op %d", ErrMalformedCommand, b[0])
	}
	if len(rest) != 0 {
		return Command{}, fmt.Errorf("%w: %d trailing bytes after %s", ErrMalformedCommand, len(rest), c.Op)
	}
	return c, nil
}

// readString reads a uvarint length and that many bytes from b, and returns
// them as a new string together with the bytes after them.
func readString(b []byte) (string, []byte, error) {
	n, size := binary.Uvarint(b)
	switch {
	case size == 0:
		return "", nil, errors.New("missing length")
	case size < 0:
		return "", nil, errors.New("length overflows 64 bits")
	}
	b = b[size:]
	// Compare as uint64 so a huge length cannot wrap when converted to int.
	if n > uint64(len(b)) {
		return "", nil, fmt.Errorf("length %d exceeds the %d bytes left", n, len(b))
	}
	return string(b[:n]), b[n:], nil
}
