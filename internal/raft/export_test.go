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
