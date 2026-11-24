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
// owns their format. EncodePut and EncodeDelete build a command and Apply,
// which makes *Store a raft.StateMachine, decodes and executes it.
// DecodeCommand, Command and Op are exported for tests and for tools that
// inspect a log; the apply loop only needs the encoders. A command
// is one op byte followed by length-prefixed strings, where each length is
// an unsigned varint (encoding/binary's Uvarint):
//
//	put:    0x01 uvarint(len(key)) key uvarint(len(value)) value
//	delete: 0x02 uvarint(len(key)) key
//
// Keys and values are arbitrary bytes; nothing requires them to be valid
// UTF-8. A command must use every byte it is given: an unknown op, a length
// that runs past the end, or trailing bytes make it malformed. New kinds of
// command get new op bytes, so existing encodings never change meaning. See
// DECISIONS.md D013 for why this format and not encoding/gob or JSON, and
// why a new op may only be proposed once every node can decode it.
//
// # Malformed commands
//
// A command Apply cannot decode is logged and skipped, and its index still
// counts as applied. Every replica holds the same bytes at the same index, so
// every replica skips it, and the replicas stay identical. Panicking instead
// would crash every replica at the same index, and again each time they
// replayed their log after restarting.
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
// reports how far through the log it has got.
type Store struct {
	logger *slog.Logger

	mu          sync.RWMutex
	data        map[string]string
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
	return &Store{logger: logger.With("component", "store"), data: make(map[string]string)}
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

// Put sets key to value, overwriting any existing value. It bypasses the
// log and does not change LastApplied; once writes go through Raft (#8),
// Apply is the only way replicated state should change.
func (s *Store) Put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// Delete removes key. Deleting a missing key is not an error. Like Put, it
// bypasses the log and does not change LastApplied.
func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
