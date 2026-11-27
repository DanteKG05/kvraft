package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sync"
)

// This file holds the Persister dependency and its two implementations:
// MemoryPersister for tests and simulated restarts, which keeps everything
// in memory, and FilePersister, which keeps currentTerm and votedFor on disk
// (DECISIONS.md D008, D015). Neither stores the log durably yet: the log
// methods are in place (D016) and a log file for FilePersister is the rest
// of M3.

// PersistentState is the part of Figure 2's "persistent state on all
// servers" that is a small record that is rewritten as a whole: currentTerm
// and votedFor.
// Both must reach stable storage before the node answers an RPC, otherwise
// a node that crashes and restarts could vote twice in the same term
// (§5.2: "each server will vote for at most one candidate in a given term").
//
// The third piece of persistent state, the log, is not here. It grows
// entry by entry and is truncated on conflicts, so it is persisted
// incrementally through Persister.AppendEntries rather than rewritten with
// every term or vote change; see DECISIONS.md D008 and D016.
type PersistentState struct {
	// CurrentTerm is the node's currentTerm.
	CurrentTerm int
	// VotedFor is the node's votedFor in CurrentTerm, or "" if it has not
	// voted.
	VotedFor string
}

// Persister keeps a node's persistent state (Figure 2) on stable storage, so
// that a restarted node resumes from the term, vote and log it last saved:
// currentTerm and votedFor as one small record (SaveState, LoadState) and
// the log as a sequence of incremental writes (AppendEntries, LoadLog).
//
// A Node calls SaveState and AppendEntries with its mutex held, before it
// replies to the RPC that changed the state, and only changes its in-memory
// state if the call succeeded. Implementations should be fast, since their
// cost is paid with the node's mutex held (a durable one pays for its
// fsyncs there, D015), and must not call back into the Node.
type Persister interface {
	// SaveState replaces the stored state with s. When SaveState returns
	// nil, s must survive a crash of the process (for an on-disk
	// implementation: written and synced).
	SaveState(s PersistentState) error
	// LoadState returns the most recently saved state, or the zero
	// PersistentState (term 0, no vote) if nothing has been saved yet.
	LoadState() (PersistentState, error)

	// AppendEntries deletes the stored log entries at index from and after,
	// then stores entries as the entries at index from, from+1, and so on.
	// Indices are the paper's (D005): the first entry is at index 1, and
	// the sentinel at index 0 is never stored. from must be between 1 and
	// one past the last stored index, so the stored log never has a gap;
	// with no entries the call only truncates. When it returns nil the
	// entries must survive a crash of the process; when it returns an error
	// the stored log is unchanged (an on-disk implementation that cannot
	// promise that must say what it does promise). It must copy entries,
	// including their commands: the caller keeps using them.
	AppendEntries(from int, entries []LogEntry) error
	// LoadLog returns every stored log entry in order, the first at index 1,
	// or no entries if nothing has been stored. The caller may keep and
	// modify the result; it shares nothing with the Persister.
	LoadLog() ([]LogEntry, error)
}

// cloneEntries returns a copy of entries that shares no memory with it,
// commands included. A Persister uses it so that what it stores and what it
// hands out cannot be changed by its callers.
func cloneEntries(entries []LogEntry) []LogEntry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]LogEntry, len(entries))
	for i, e := range entries {
		out[i] = LogEntry{Term: e.Term, Command: bytes.Clone(e.Command)}
	}
	return out
}

// MemoryPersister is a Persister that keeps the state and the log in memory.
// It does not survive a process crash, so it is only for tests and for
// simulated restarts within one process (build a new Node with the same
// MemoryPersister). FilePersister is the durable implementation of the
// term and vote.
//
// The zero value is ready to use. A MemoryPersister is safe for concurrent
// use.
type MemoryPersister struct {
	mu    sync.Mutex
	state PersistentState
	// log holds the entries from index 1: log[i] is the entry at index i+1.
	log []LogEntry
}

// SaveState stores s. It never fails.
func (p *MemoryPersister) SaveState(s PersistentState) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = s
	return nil
}

// LoadState returns the last state passed to SaveState, or the zero
// PersistentState if SaveState has not been called.
func (p *MemoryPersister) LoadState() (PersistentState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state, nil
}

// AppendEntries implements Persister. It fails, and changes nothing, if from
// is below 1 or leaves a gap after the last stored entry.
func (p *MemoryPersister) AppendEntries(from int, entries []LogEntry) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if from < 1 || from > len(p.log)+1 {
		return fmt.Errorf("raft: cannot store entries from index %d: the stored log has %d entries", from, len(p.log))
	}
	// p.log is this persister's own array (every entry went through
	// cloneEntries), so cutting it back and appending in place is safe.
	p.log = append(p.log[:from-1], cloneEntries(entries)...)
	return nil
}

// LoadLog returns a copy of the stored entries.
func (p *MemoryPersister) LoadLog() ([]LogEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneEntries(p.log), nil
}

// File format of a FilePersister, all integers big-endian (D015):
//
//	offset 0   4 bytes  magic "KVRS"
//	offset 4   1 byte   format version, currently 1
//	offset 5   8 bytes  currentTerm (uint64, at most math.MaxInt)
//	offset 13  4 bytes  n, the length of votedFor
//	offset 17  n bytes  votedFor
//	then       4 bytes  CRC-32 (IEEE) of everything before it
//
// A record is exactly 21+n bytes. Decoding rejects anything else, so a
// truncated, extended or bit-flipped file is an error and not a vote
// the node has quietly forgotten.
const (
	stateMagic      = "KVRS"
	stateVersion    = 1
	stateHeaderSize = len(stateMagic) + 1 + 8 + 4
	stateTrailer    = 4 // CRC-32
)

// errCorruptState is wrapped by the errors LoadState returns for a file
// that is not a valid record.
var errCorruptState = errors.New("corrupt persistent state file")

// encodeState returns the file contents for s. It fails for a state that
// no node produces (a negative term) rather than writing a record that
// LoadState would refuse.
func encodeState(s PersistentState) ([]byte, error) {
	if s.CurrentTerm < 0 {
		return nil, fmt.Errorf("raft: cannot persist negative term %d", s.CurrentTerm)
	}
	if uint64(len(s.VotedFor)) > math.MaxUint32 {
		return nil, fmt.Errorf("raft: cannot persist a votedFor of %d bytes", len(s.VotedFor))
	}
	b := make([]byte, 0, stateHeaderSize+len(s.VotedFor)+stateTrailer)
	b = append(b, stateMagic...)
	b = append(b, stateVersion)
	b = binary.BigEndian.AppendUint64(b, uint64(s.CurrentTerm))
	b = binary.BigEndian.AppendUint32(b, uint32(len(s.VotedFor)))
	b = append(b, s.VotedFor...)
	b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	return b, nil
}

// decodeState is the inverse of encodeState.
func decodeState(b []byte) (PersistentState, error) {
	if len(b) < stateHeaderSize+stateTrailer {
		return PersistentState{}, fmt.Errorf("%w: %d bytes is shorter than the smallest record (%d)",
			errCorruptState, len(b), stateHeaderSize+stateTrailer)
	}
	if string(b[:len(stateMagic)]) != stateMagic {
		return PersistentState{}, fmt.Errorf("%w: bad magic %q", errCorruptState, b[:len(stateMagic)])
	}
	if v := b[len(stateMagic)]; v != stateVersion {
		return PersistentState{}, fmt.Errorf("%w: unsupported version %d", errCorruptState, v)
	}
	body, sum := b[:len(b)-stateTrailer], binary.BigEndian.Uint32(b[len(b)-stateTrailer:])
	if got := crc32.ChecksumIEEE(body); got != sum {
		return PersistentState{}, fmt.Errorf("%w: checksum %08x, record says %08x", errCorruptState, got, sum)
	}
	term := binary.BigEndian.Uint64(b[len(stateMagic)+1:])
	n := binary.BigEndian.Uint32(b[len(stateMagic)+1+8:])
	if term > math.MaxInt {
		return PersistentState{}, fmt.Errorf("%w: term %d is out of range", errCorruptState, term)
	}
	if uint64(n) != uint64(len(body)-stateHeaderSize) {
		return PersistentState{}, fmt.Errorf("%w: votedFor length %d does not match the record's %d remaining bytes",
			errCorruptState, n, len(body)-stateHeaderSize)
	}
	return PersistentState{CurrentTerm: int(term), VotedFor: string(body[stateHeaderSize:])}, nil
}

// FilePersister is a Persister that keeps the state in one file, so that it
// survives a crash of the process or the machine.
//
// SaveState writes the record to a temporary file next to the real one,
// fsyncs it, renames it over the real file, and fsyncs the directory. The
// rename is atomic, so after a crash the file holds either the previous
// record or the new one, never a mixture; the directory fsync makes the
// rename itself durable before SaveState returns. A leftover temporary
// file from a crash is ignored by LoadState and overwritten by the next
// SaveState.
//
// FilePersister does not store the log yet (D016). Its AppendEntries fails
// with errLogNotDurable, and a node over it therefore cannot accept an
// entry: it can still elect leaders and vote, but a leader's Propose returns
// ok false and a follower answers every AppendEntries that carries entries
// with Success false. That is deliberate. Keeping the log in memory instead
// would let a restarted node vote as if its log were empty, which breaks
// the election restriction (§5.4.1), and failing the append is the one
// choice that cannot do harm. The log file is the next step of M3.
//
// The directory of the path must already exist. It assumes a POSIX
// file system, where a directory can be fsynced. A FilePersister is safe
// for concurrent use by one process; two processes must not share a path.
type FilePersister struct {
	path string
	mu   sync.Mutex // serializes SaveState: all saves use the same temporary file
}

var _ Persister = (*FilePersister)(nil)

// NewFilePersister returns a FilePersister that stores its record at path.
// It touches no file until SaveState or LoadState is called.
func NewFilePersister(path string) *FilePersister {
	return &FilePersister{path: path}
}

// SaveState durably replaces the stored state with s. If it returns an
// error the file holds the previous record or, if the failure came after
// the rename (the directory fsync), possibly s. Either is safe for a node
// that treats the save as failed and keeps its old state: it refuses the
// vote, and after a crash it may remember a vote it never granted, which
// only makes it refuse more (D015).
func (p *FilePersister) SaveState(s PersistentState) error {
	data, err := encodeState(s)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	tmpPath := p.path + ".tmp"
	tmp, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("raft: saving state: %w", err)
	}
	// Until the rename succeeds, a failure closes and removes the temporary
	// file so that a half-written one does not stay behind. A second Close
	// after the successful one below only returns an error, which is ignored.
	renamed := false
	defer func() {
		if !renamed {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	// O_TRUNC keeps the mode of a leftover file from a crash; set it again.
	if err := tmp.Chmod(0o600); err != nil {
		return fmt.Errorf("raft: saving state: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("raft: saving state: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("raft: saving state: syncing %s: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("raft: saving state: %w", err)
	}
	if err := os.Rename(tmpPath, p.path); err != nil {
		return fmt.Errorf("raft: saving state: %w", err)
	}
	renamed = true
	if err := syncDir(filepath.Dir(p.path)); err != nil {
		return fmt.Errorf("raft: saving state: syncing directory: %w", err)
	}
	return nil
}

// LoadState returns the stored state, or the zero PersistentState if the
// file does not exist (a node that has never saved). A file that exists but
// is not a valid record is an error, so that NewNode refuses to start
// instead of forgetting a vote.
func (p *FilePersister) LoadState() (PersistentState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	data, err := os.ReadFile(p.path)
	if errors.Is(err, fs.ErrNotExist) {
		return PersistentState{}, nil
	}
	if err != nil {
		return PersistentState{}, fmt.Errorf("raft: loading state: %w", err)
	}
	s, err := decodeState(data)
	if err != nil {
		return PersistentState{}, fmt.Errorf("raft: loading state from %s: %w", p.path, err)
	}
	return s, nil
}

// errLogNotDurable is what FilePersister.AppendEntries returns until the
// log file exists (D016).
var errLogNotDurable = errors.New("raft: FilePersister cannot store the log yet")

// AppendEntries always fails with errLogNotDurable; see the FilePersister
// doc. Both this and errLogNotDurable go away when the log file lands.
func (p *FilePersister) AppendEntries(_ int, _ []LogEntry) error {
	return errLogNotDurable
}

// LoadLog returns no entries: nothing can have been stored (D016).
func (p *FilePersister) LoadLog() ([]LogEntry, error) {
	return nil, nil
}

// syncDir fsyncs the directory dir, making a rename or file creation in it
// durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}
