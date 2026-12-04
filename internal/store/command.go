package store

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// This file holds the encoding of the commands the store applies. The
// format is described in the package documentation and DECISIONS.md D013
// and D020.

// ErrMalformedCommand is returned by DecodeCommand for bytes that are not
// exactly one well-formed command.
var ErrMalformedCommand = errors.New("store: malformed command")

// Op is the operation a Command performs. Its value is the first byte of that
// operation's encoding.
type Op uint8

const (
	// OpPut sets Key to Value.
	OpPut Op = 1
	// OpDelete removes Key.
	OpDelete Op = 2
)

// requestTag is the first byte of a put or delete wrapped with the client
// request that sent it (EncodeRequest). It is not an operation, so it is not
// an Op, but it shares the first byte with the Op values and must differ from
// all of them.
const requestTag byte = 3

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
	// ClientID names the client whose request this is. It is "" for a
	// command that was not wrapped with EncodeRequest, which Apply executes
	// every time it appears in the log.
	ClientID string
	// RequestID numbers the request among ClientID's requests. It is 0 when
	// ClientID is "".
	RequestID uint64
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

// EncodeRequest wraps command, the encoding of a put or a delete, as request
// requestID of client clientID, so that Apply executes it at most once even
// if it reaches the log more than once. A retry must carry the same two IDs.
//
// A client has one request outstanding at a time and numbers its requests in
// strictly increasing order: Apply skips a request whose ID is not higher
// than the last one it executed for that client (DECISIONS.md D020).
//
// clientID must not be empty, and command must come from EncodePut or
// EncodeDelete. EncodeRequest checks neither; DecodeCommand rejects the
// result, so Apply would skip it as malformed.
func EncodeRequest(clientID string, requestID uint64, command []byte) []byte {
	b := make([]byte, 0, 1+2*binary.MaxVarintLen64+len(clientID)+len(command))
	b = append(b, requestTag)
	b = appendString(b, clientID)
	b = binary.AppendUvarint(b, requestID)
	return append(b, command...)
}

// appendString appends s to b as a uvarint length followed by its bytes.
func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// DecodeCommand decodes a command produced by EncodePut, EncodeDelete or
// EncodeRequest. For a request it returns the wrapped put or delete with
// ClientID and RequestID set.
//
// It returns an error wrapping ErrMalformedCommand if b is empty, has an
// unknown op, a truncated or oversized length or number, or bytes left over
// after the command, or if it is a request with an empty client ID or one
// that does not wrap a put or a delete. The returned strings are copies, so
// b is not retained.
func DecodeCommand(b []byte) (Command, error) {
	if len(b) == 0 || b[0] != requestTag {
		return decodeWrite(b)
	}
	clientID, rest, err := readString(b[1:])
	if err != nil {
		return Command{}, fmt.Errorf("%w: request client ID: %v", ErrMalformedCommand, err)
	}
	if clientID == "" {
		return Command{}, fmt.Errorf("%w: request with an empty client ID", ErrMalformedCommand)
	}
	requestID, size := binary.Uvarint(rest)
	if size <= 0 {
		return Command{}, fmt.Errorf("%w: request ID is missing or overflows 64 bits", ErrMalformedCommand)
	}
	wrapped := rest[size:]
	if len(wrapped) > 0 && wrapped[0] == requestTag {
		return Command{}, fmt.Errorf("%w: request inside a request", ErrMalformedCommand)
	}
	c, err := decodeWrite(wrapped)
	if err != nil {
		return Command{}, fmt.Errorf("%w (in request %d of client %q)", err, requestID, clientID)
	}
	c.ClientID, c.RequestID = clientID, requestID
	return c, nil
}

// decodeWrite decodes the encoding of a put or a delete, which is a whole
// command or the part of a request after its IDs.
func decodeWrite(b []byte) (Command, error) {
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
