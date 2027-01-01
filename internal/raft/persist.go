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
// in memory, and FilePersister, which keeps currentTerm and votedFor in one
// file, the log in another and the snapshot in a third (DECISIONS.md D008,
// D015, D016, D017, D025). The state file's code is here, the log file's is
// in logfile.go and the snapshot file's in snapshotfile.go.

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

// Snapshot is the state machine's state after every entry up to and
// including LastIncludedIndex has been applied: what a node keeps in place of
// those entries once it discards them (§7). The zero value means no
// snapshot.
type Snapshot struct {
	// LastIncludedIndex is the index of the last entry the snapshot covers
	// (§7, "last included index").
	LastIncludedIndex int
	// LastIncludedTerm is that entry's term, which the AppendEntries
	// consistency check and the election restriction (§5.4.1) still need
	// once the entry is gone.
	LastIncludedTerm int
	// Data is the state machine's serialized state. Raft does not interpret
	// it.
	Data []byte
}

// checkSnapshot returns an error if s is not a snapshot of a log: the last
// entry it includes is a real one, so its index and term are at least 1.
func checkSnapshot(s Snapshot) error {
	if s.LastIncludedIndex < 1 || s.LastIncludedTerm < 1 {
		return fmt.Errorf("invalid snapshot: last included index %d and term %d must both be at least 1",
			s.LastIncludedIndex, s.LastIncludedTerm)
	}
	return nil
}

// Persister keeps a node's persistent state (Figure 2) on stable storage, so
// that a restarted node resumes from the term, vote and log it last saved:
// currentTerm and votedFor as one small record (SaveState, LoadState) and
// the log as a sequence of incremental writes (AppendEntries, LoadLog). It
// also keeps the latest snapshot (SaveSnapshot, LoadSnapshot; §7) and can
// discard the prefix of the log that a snapshot covers (CompactLog,
// LoadLogBase). A Node with a SnapshotThreshold does both (D027). A snapshot
// that did not come from this log can reach past it or disagree with it,
// which is what InstallLogBase is for (D028).
//
// The stored log starts after its base: the index and term of the last entry
// it no longer covers, because CompactLog discarded it or InstallLogBase
// replaced it with a snapshot's last entry. Both are 0 until one of them has
// done so. The first stored entry is the one at base index+1.
//
// A Node calls SaveState and AppendEntries with its mutex held, before it
// replies to the RPC that changed the state, and only changes its in-memory
// state if the call succeeded. Those two should be fast, since their cost is
// paid with the node's mutex held (a durable implementation pays for its
// fsyncs there, D015). SaveSnapshot takes longer the larger the state is, so
// the snapshot methods must be safe to call while the others run, which
// leaves a Node free to call them without its mutex. No implementation may
// call back into the Node.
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
	// Indices are the paper's (D005): the log's first entry has index 1, and
	// the sentinel at index 0 is never stored. from must be after the base
	// and at most one past the last stored index (the base index, if no
	// entry is stored), so the stored log never has a gap;
	// with no entries the call only truncates. When it returns nil the
	// entries must survive a crash of the process; when it returns an error
	// the stored log is unchanged (an on-disk implementation that cannot
	// promise that must say what it does promise). It must copy entries,
	// including their commands: the caller keeps using them.
	AppendEntries(from int, entries []LogEntry) error
	// LoadLog returns every stored log entry in order, the first at the
	// base index+1, or no entries if none is stored. The caller may keep and
	// modify the result; it shares nothing with the Persister.
	LoadLog() ([]LogEntry, error)

	// CompactLog discards the stored entries up to and including index and
	// makes index, with the term of the entry there, the new base. The
	// entries after it keep their indices. An index at or below the base is
	// already discarded and changes nothing; a negative index, or one past
	// the last stored entry, is an error. When it returns nil the result
	// must survive a crash of the process. A crash or an error leaves the
	// log either as it was or compacted, never anything else, and an
	// implementation that cannot tell which refuses every later
	// AppendEntries, CompactLog and InstallLogBase. It does not look at the
	// snapshot: the caller must first have saved one that covers index, since
	// the discarded entries cannot be recovered (§7).
	CompactLog(index int) error
	// InstallLogBase makes the stored log follow on from a snapshot whose
	// last included entry is at index with term (§7, InstallSnapshot
	// receiver rules 6 and 7), whether or not the log has that entry. The new
	// base is (index, term). If the log has an entry at index with that term,
	// the entries after it are kept, as CompactLog(index) keeps them.
	// Otherwise the log ends before index or disagrees with the snapshot
	// there, and every entry is discarded.
	//
	// An index below the base, or the base itself with its term, changes
	// nothing. It is an error for index or term to be below 1, for term to
	// differ from the base's at the base's index, and for term to be below
	// the base's at a later index: a discarded entry was committed, and terms
	// never decrease along a log. Durability, atomicity and failure are as
	// for CompactLog, and so is the caller's duty to have saved the snapshot
	// first.
	InstallLogBase(index, term int) error
	// LoadLogBase returns the index and term of the log's base, or 0 and 0 if
	// it has none.
	LoadLogBase() (index, term int, err error)

	// SaveSnapshot replaces the stored snapshot with s, whose last included
	// index and term must both be at least 1. When it returns nil, s must
	// survive a crash of the process. The replacement is atomic: after an
	// error or a crash the stored snapshot is the previous one or s, never a
	// mixture, and after an error it is the previous one (an implementation
	// that cannot promise that must say what it does promise). It does not
	// compare s with the snapshot it replaces and it leaves the stored log
	// alone. It must not keep s.Data: the caller may reuse it.
	SaveSnapshot(s Snapshot) error
	// LoadSnapshot returns the most recently saved snapshot, or the zero
	// Snapshot if none has been saved. Empty Data is returned as nil. The
	// caller may keep and modify the result; it shares nothing with the
	// Persister.
	LoadSnapshot() (Snapshot, error)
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

// MemoryPersister is a Persister that keeps the state, the log and the
// snapshot in memory.
// It does not survive a process crash, so it is only for tests and for
// simulated restarts within one process (build a new Node with the same
// MemoryPersister). FilePersister is the durable implementation.
//
// The zero value is ready to use. A MemoryPersister is safe for concurrent
// use.
type MemoryPersister struct {
	mu    sync.Mutex
	state PersistentState
	// log holds the entries after base: log[i] is the entry at index
	// base+i+1.
	log            []LogEntry
	base, baseTerm int
	snapshot       Snapshot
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
// is at or below the base or leaves a gap after the last stored entry.
func (p *MemoryPersister) AppendEntries(from int, entries []LogEntry) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := checkAppendFrom(from, p.base, len(p.log)); err != nil {
		return err
	}
	// p.log is this persister's own array (every entry went through
	// cloneEntries), so cutting it back and appending in place is safe.
	p.log = append(p.log[:from-p.base-1], cloneEntries(entries)...)
	return nil
}

// checkAppendFrom returns an error unless entries may be stored from index
// from in a log of n entries after base.
func checkAppendFrom(from, base, n int) error {
	if from <= base || from > base+n+1 {
		return fmt.Errorf("raft: cannot store entries from index %d: the stored log has %d entries after index %d", from, n, base)
	}
	return nil
}

// checkCompactIndex returns an error unless CompactLog(index) is a valid
// call on a log of n entries after base.
func checkCompactIndex(index, base, n int) error {
	if index < 0 || index > base+n {
		return fmt.Errorf("raft: cannot compact the log up to index %d: the stored log has %d entries after index %d", index, n, base)
	}
	return nil
}

// holdsEntry reports whether log, which starts after base, has an entry at
// index with term. index must be after base.
func holdsEntry(log []LogEntry, base, index, term int) bool {
	n := index - base
	return n <= len(log) && log[n-1].Term == term
}

// afterInstall works out InstallLogBase(index, term) for a log that holds log
// after (base, baseTerm). If changed is true the log's base becomes (index,
// term) and its entries kept, which is a part of log; otherwise the log stays
// as it is.
func afterInstall(index, term, base, baseTerm int, log []LogEntry) (kept []LogEntry, changed bool, err error) {
	switch {
	case index < 1 || term < 1:
		return nil, false, fmt.Errorf("raft: cannot install a log base at index %d, term %d: both must be at least 1", index, term)
	case index == base && term != baseTerm, index > base && term < baseTerm:
		return nil, false, fmt.Errorf("raft: cannot install a log base at index %d, term %d: the stored log starts after index %d, term %d",
			index, term, base, baseTerm)
	case index <= base:
		return nil, false, nil
	}
	if holdsEntry(log, base, index, term) {
		return log[index-base:], true, nil
	}
	return nil, true, nil
}

// InstallLogBase implements Persister.
func (p *MemoryPersister) InstallLogBase(index, term int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	kept, changed, err := afterInstall(index, term, p.base, p.baseTerm, p.log)
	if err != nil || !changed {
		return err
	}
	p.base, p.baseTerm = index, term
	// A new array, so that the discarded entries can be freed.
	p.log = append([]LogEntry(nil), kept...)
	return nil
}

// CompactLog implements Persister. It fails, and changes nothing, only for a
// negative index or one past the last stored entry.
func (p *MemoryPersister) CompactLog(index int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := checkCompactIndex(index, p.base, len(p.log)); err != nil {
		return err
	}
	if index <= p.base {
		return nil
	}
	n := index - p.base // entries to discard
	p.base, p.baseTerm = index, p.log[n-1].Term
	// A new array, so that the discarded entries can be freed.
	p.log = append([]LogEntry(nil), p.log[n:]...)
	return nil
}

// LoadLogBase returns the base of the stored log. It never fails.
func (p *MemoryPersister) LoadLogBase() (index, term int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.base, p.baseTerm, nil
}

// LoadLog returns a copy of the stored entries.
func (p *MemoryPersister) LoadLog() ([]LogEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneEntries(p.log), nil
}

// SaveSnapshot stores a copy of s. It fails, and changes nothing, only for a
// last included index or term below 1.
func (p *MemoryPersister) SaveSnapshot(s Snapshot) error {
	if err := checkSnapshot(s); err != nil {
		return fmt.Errorf("raft: %w", err)
	}
	// Appending to nil copies, and leaves empty data as nil.
	s.Data = append([]byte(nil), s.Data...)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.snapshot = s
	return nil
}

// LoadSnapshot returns a copy of the stored snapshot.
func (p *MemoryPersister) LoadSnapshot() (Snapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.snapshot
	s.Data = bytes.Clone(s.Data)
	return s, nil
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

// FilePersister is a Persister that keeps the state, the log and the snapshot
// in files, so that they survive a crash of the process or the machine.
//
// The state is one small record in the file at the path given to
// NewFilePersister. SaveState writes it to a temporary file next to the
// real one, fsyncs it, renames it over the real file, and fsyncs the
// directory. The rename is atomic, so after a crash the file holds either
// the previous record or the new one, never a mixture; the directory fsync
// makes the rename itself durable before SaveState returns. A leftover
// temporary file from a crash is ignored by LoadState and overwritten by
// the next SaveState.
//
// The log is a file at the same path plus ".log", with one checksummed
// record appended per AppendEntries call, so a call is atomic with
// respect to a crash and a half-written last record is dropped when the log
// is loaded (D017; the format is in logfile.go). CompactLog and
// InstallLogBase replace the whole file the way the state file is replaced
// (D026).
//
// The snapshot is one record in the file at the same path plus ".snapshot",
// replaced the way the state file is (D025; the format is in
// snapshotfile.go). It has a lock of its own, so that writing a large
// snapshot does not make a save of the state or the log wait for it.
//
// The directory of the path must already exist. It assumes a POSIX
// file system, where a directory can be fsynced. A FilePersister is safe
// for concurrent use by one process; two processes must not share a path.
type FilePersister struct {
	path string
	mu   sync.Mutex // serializes SaveState (all saves use the same temporary file) and the log file's operations

	// The log file's bookkeeping, all guarded by mu (see logfile.go).
	logF        logFile // open on the first write
	logKnown    bool    // logLen has been read from the file
	logLen      int     // entries stored
	logBase     int     // index of the log's base
	logBaseTerm int     // term of the entry at logBase
	logValid    int64   // length of the header and the complete records
	logOnDisk   int64   // length of the file when it was last read or written
	logBroken   error   // set when the file's state is unknown after a failure

	// openTemp creates the temporary file that replaceFile writes, openLog
	// opens the log file for openLogLocked, and syncDir makes a rename or a
	// new file in a directory durable. They are the functions of the same
	// names except in tests, which make a write, an fsync or the directory
	// fsync fail.
	openTemp func(path string) (tempFile, error)
	openLog  func(path string) (logFile, error)
	syncDir  func(dir string) error

	snapshotMu sync.Mutex // serializes the snapshot file's operations
}

var _ Persister = (*FilePersister)(nil)

// NewFilePersister returns a FilePersister that stores its state record at
// path, its log at path+".log" and its snapshot at path+".snapshot". It
// touches no file until one of its methods is called.
func NewFilePersister(path string) *FilePersister {
	return &FilePersister{path: path, openTemp: openTemp, openLog: openLog, syncDir: syncDir}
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
	if err := p.replaceFile(p.path, data); err != nil {
		return fmt.Errorf("raft: saving state: %w", err)
	}
	return nil
}

// errRenameNotSynced is wrapped by the error replaceFile returns when the
// new file is in place but the rename may not survive a crash.
var errRenameNotSynced = errors.New("file replaced, but the rename may not be durable")

// tempFile is the part of *os.File that replaceFile uses on its temporary
// file, so that a test can make the write or the fsync fail.
type tempFile interface {
	Write(b []byte) (int, error)
	Chmod(mode os.FileMode) error
	Sync() error
	Close() error
}

// openTemp creates or truncates the file at path for writing, with mode 0600.
// It is the default of FilePersister.openTemp; a test replaces the field to
// make a write or an fsync fail.
func openTemp(path string) (tempFile, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// replaceFile durably replaces the contents of the file at path with data: it
// writes path+".tmp", fsyncs it, renames it over path and fsyncs the directory
// with p.syncDir. The rename is atomic, so after a crash path holds its old
// contents or data. An error leaves path as it was, except an error from the
// directory fsync, which comes after the rename and wraps errRenameNotSynced.
// Calls for one path must not overlap, since they share the temporary file;
// the callers hold p.mu (state, log) or p.snapshotMu (snapshot).
func (p *FilePersister) replaceFile(path string, data []byte) error {
	tmpPath := path + ".tmp"
	tmp, err := p.openTemp(tmpPath)
	if err != nil {
		return err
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
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("syncing %s: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	renamed = true
	if err := p.syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("%w: syncing directory: %w", errRenameNotSynced, err)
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
