// Package store implements the state machine that Raft replicates: a simple,
// thread-safe, in-memory key-value map.
//
// Raft guarantees every node applies the same commands in the same order, so
// the store itself must be deterministic: given the same sequence of commands,
// every replica ends up in the same state.
//
// # Commands
//
// Raft replicates commands as opaque bytes (DECISIONS.md D005); this package
// owns their format. EncodePut and EncodeDelete build a command,
// EncodeRequest wraps one with the client request that sent it, and Apply,
// which makes *Store a raft.StateMachine, decodes and executes it.
// DecodeCommand, Command and Op are exported for tests and for tools that
// inspect a log; the apply loop only needs the encoders. A command
// is one op byte followed by its fields, where a string is prefixed with its
// length and each length and number is an unsigned varint (encoding/binary's
// Uvarint):
//
//	put:     0x01 uvarint(len(key)) key uvarint(len(value)) value
//	delete:  0x02 uvarint(len(key)) key
//	request: 0x03 uvarint(len(clientID)) clientID uvarint(requestID) command
//
// A request's command is a complete put or delete as above, and its client
// ID is not empty. Keys, values and client IDs are arbitrary bytes; nothing
// requires them to be valid UTF-8. A command must use every byte it is given:
// an unknown op, a length that runs past the end, or trailing bytes make it
// malformed. New kinds of command get new op bytes, so existing encodings
// never change meaning. See DECISIONS.md D013 for why this format and not
// encoding/gob or JSON, and why a new op may only be proposed once every node
// can decode it.
//
// # Client requests
//
// A client that does not learn the outcome of a write retries it, and both
// copies can be committed. Wrapped as a request, the copies carry the same
// client ID and request ID, and the store remembers the highest request ID it
// has executed for each client: a request that is not higher changes nothing,
// though its index still counts as applied (§8). The table is part of the
// replicated state, built only from the log, so every replica skips the same
// entries and a replay rebuilds it. This relies on a client having one
// request outstanding at a time; see DECISIONS.md D020.
//
// # Snapshots
//
// Snapshot returns the replicated state as bytes and Restore loads it back
// (DECISIONS.md D023). The state is the map, the table of client sessions
// above and LastApplied; the sessions are included because a replica restored
// without them would execute a duplicate request that the others skip. The
// encoding uses the same strings and unsigned varints as commands, and is
// deterministic: keys and client IDs are in increasing byte order, so equal
// states have equal bytes.
//
//	snapshot: 0x01 uvarint(lastApplied)
//	          uvarint(n) n times (string(key) string(value))
//	          uvarint(m) m times (string(clientID) uvarint(requestID))
//
// where string(x) is uvarint(len(x)) followed by x. Restore requires every
// byte to be used, the keys to be strictly increasing and the client IDs to
// be strictly increasing, non-empty and paired with a request ID of at least
// 1, so each state has exactly one valid encoding and a damaged snapshot is
// rejected instead of half loaded. The bytes carry no checksum: whatever
// stores them on disk is expected to add one.
//
// # Malformed commands
//
// A command Apply cannot decode is logged and skipped, and its index still
// counts as applied. Every replica holds the same bytes at the same index, so
// every replica skips it, and the replicas stay identical. Panicking instead
// would crash every replica at the same index, and again each time they
// replayed their log after restarting.
//
// # The no-op
//
// An empty command is not malformed in Apply: it is the no-op entry that a
// Raft leader appends when it is elected (§8, DECISIONS.md D018) and for
// each read barrier (D021). Apply executes nothing
// and logs nothing, and the index still counts as applied, so LastApplied
// stays equal to Raft's own lastApplied. DecodeCommand still rejects empty
// input, since a client command is never empty.
package store

import (
	"errors"
	"log/slog"
	"sync"
)

// ErrNotFound is returned when a key does not exist.
var ErrNotFound = errors.New("store: key not found")

// Store is a thread-safe in-memory key-value map, and the state machine
// Raft replicates: Apply executes committed commands and LastApplied
// reports how far through the log it has got. Apply is the only way to
// change it, so LastApplied always describes the map (DECISIONS.md D013).
type Store struct {
	logger *slog.Logger

	mu   sync.RWMutex
	data map[string]string
	// sessions maps a client ID to the highest request ID executed for it
	// (DECISIONS.md D020). It is replicated state, like data: a snapshot
	// has to carry it.
	sessions    map[string]uint64
	lastApplied int // index of the last command Apply accepted; 0 if none
}

// New returns an empty Store that logs to slog.Default().
func New() *Store {
	return NewWithLogger(slog.Default())
}

// NewWithLogger returns an empty Store that logs what Apply skips to
// logger, with a "component" attribute of "store". A nil logger means
// slog.Default().
func NewWithLogger(logger *slog.Logger) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	return &Store{
		logger:   logger.With("component", "store"),
		data:     make(map[string]string),
		sessions: make(map[string]uint64),
	}
}

// Get returns the value for key, or ErrNotFound.
func (s *Store) Get(key string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	if !ok {
		return "", ErrNotFound
	}
	return v, nil
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
