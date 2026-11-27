package raft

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
// the result is the entry at index i+1. Cluster tests use it to check that
// logs converge and that committed entries never change.
func (n *Node) Log() []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]LogEntry, len(n.log)-1)
	copy(out, n.log[1:])
	return out
}

// StoredLog returns the log entries n's Persister holds, in the form Log
// uses. Cluster tests compare it with Log: the two must always be equal
// (DECISIONS.md D016).
func (n *Node) StoredLog() []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	out, err := n.persister.LoadLog()
	if err != nil {
		panic(err)
	}
	return out
}
