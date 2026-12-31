package raft

import "fmt"

// This file exports internals to the external raft_test package, which
// holds the multi-node tests that use internal/transport (DECISIONS.md
// D006). It is compiled only into the test binary.

// WaitForRPCs blocks until every RPC goroutine n has started so far has
// finished, including the processing of its reply. Tests call it after
// advancing a fake clock, once the elections that the clock started have
// sent all their RPCs, to know the cluster has settled before they look
// at it.
//
// It is only correct with a fake clock, called between Advance calls:
// then nothing can start a new RPC goroutine while it waits, as
// sync.WaitGroup requires (an Add from zero must happen before Wait).
// With SystemClock a timer could fire during the wait; poll Status
// instead.
func (n *Node) WaitForRPCs() { n.wg.Wait() }

// Log returns a copy of n's log entries after the sentinel, so entry i of
// the result is the entry at index baseIndex+i+1 (index i+1 while baseIndex
// is 0). Cluster tests use it to check that logs converge and that
// committed entries never change.
func (n *Node) Log() []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	entries := n.entriesFrom(n.baseIndex + 1)
	out := make([]LogEntry, len(entries))
	copy(out, entries)
	return out
}

// BaseIndex returns the index of the last entry n has discarded from its log,
// or 0.
func (n *Node) BaseIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.baseIndex
}

// LogState returns, from one instant, so that a compaction on the apply
// loop's goroutine cannot fall between them: the index n has discarded its log
// through, its entries after that (as Log), and the entries its Persister
// holds, which must be the same ones (DECISIONS.md D016).
//
// A FilePersister is read through a second instance on the same paths, as a
// restarted process would read it. LoadLog on the node's own instance would
// re-measure the file and overwrite the bookkeeping its next AppendEntries
// relies on, so looking at the log would repair mistakes in that bookkeeping.
func (n *Node) LogState() (base int, log, stored []LogEntry, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	p := n.persister
	if fp, ok := p.(*FilePersister); ok {
		p = NewFilePersister(fp.path) // LoadLog leaves no file open
	}
	stored, err = p.LoadLog()
	if err != nil {
		return 0, nil, nil, err
	}
	storedBase, _, err := p.LoadLogBase()
	if err != nil {
		return 0, nil, nil, err
	}
	if storedBase != n.baseIndex {
		return 0, nil, nil, fmt.Errorf("stored log starts after %d, the node's after %d", storedBase, n.baseIndex)
	}
	return n.baseIndex, append([]LogEntry(nil), n.entriesFrom(n.baseIndex+1)...), stored, nil
}

// LogFile and TempFile name the interfaces through which a FilePersister
// writes its log file and the temporary file of a replaced file, so that a
// test in raft_test can wrap them (DECISIONS.md D044).
type (
	LogFile  = logFile
	TempFile = tempFile
)

// OpenTemp is the default way a FilePersister opens a temporary file, for a
// wrapper that passes the call on.
func OpenTemp(path string) (TempFile, error) { return openTemp(path) }

// Path returns the path of p's state file; the log file, the snapshot file and
// the temporary files are named after it.
func (p *FilePersister) Path() string { return p.path }

// WrapLogFile replaces p's open log file with wrap(file), and reports false
// if p has not opened its log file yet, which it does on its first write.
// The wrapper sees every write, truncation and fsync that follows.
func (p *FilePersister) WrapLogFile(wrap func(LogFile) LogFile) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.logF == nil {
		return false
	}
	p.logF = wrap(p.logF)
	return true
}

// SetOpenTemp replaces the function p opens the temporary file of a replaced
// file with (the state file, the snapshot file, a compacted log). It takes
// p.mu, which a save of the state holds but a save of the snapshot does not
// (snapshotMu), so call it only while no snapshot is being saved.
func (p *FilePersister) SetOpenTemp(f func(path string) (TempFile, error)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.openTemp = f
}

// SetSyncDir replaces the function p fsyncs a directory with.
func (p *FilePersister) SetSyncDir(f func(dir string) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.syncDir = f
}
