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
// which makes *Store a raft.StateMachine, decodes and executes it. A command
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
// DECISIONS.md D013 for why this format and not encoding/gob or JSON.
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

// Store is a thread-safe in-memory key-value map.
type Store struct {
	logger *slog.Logger

	mu          sync.RWMutex
	data        map[string]string
	lastApplied int // index of the last command passed to Apply; 0 if none
}

// New returns an empty Store that logs to slog.Default().
func New() *Store {
	return NewWithLogger(slog.Default())
}

// NewWithLogger returns an empty Store that logs commands it skips in Apply
// to logger. A nil logger means slog.Default().
func NewWithLogger(logger *slog.Logger) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	return &Store{logger: logger, data: make(map[string]string)}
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

// Put sets key to value, overwriting any existing value.
func (s *Store) Put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// Delete removes key. Deleting a missing key is not an error.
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

// Apply executes the committed command at log index index, implementing
// raft.StateMachine. Raft calls it once per committed entry, in log order.
//
//   - An index at or below LastApplied has already been applied (or is the
//     index-0 sentinel, which is never applied). Apply logs an error and
//     changes nothing, so a command is never executed twice.
//   - A command DecodeCommand rejects is logged and skipped, and index
//     becomes LastApplied (see "Malformed commands" in the package doc).
//   - Otherwise the put or delete is executed and index becomes LastApplied.
//
// An index more than one past LastApplied is accepted: the store does not
// require every index to reach it, so Raft may decide not to pass entries
// that carry no command (#33).
//
// Apply does not retain command.
func (s *Store) Apply(index int, command []byte) {
	// Decode before locking: it only reads command and copies out of it.
	c, err := DecodeCommand(command)

	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.lastApplied {
		s.logger.Error("store: apply out of order, ignored",
			"index", index, "last_applied", s.lastApplied)
		return
	}
	s.lastApplied = index
	if err != nil {
		s.logger.Error("store: skipping malformed command",
			"index", index, "len", len(command), "err", err)
		return
	}
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
	case OpDelete:
		delete(s.data, c.Key)
	}
}

// LastApplied returns the index of the last command Apply accepted
// (executed or skipped as malformed), or 0 if there has been none.
// Deduplication of client requests (M4) and snapshots (M5) use it to know
// which prefix of the log the store reflects.
func (s *Store) LastApplied() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastApplied
}
