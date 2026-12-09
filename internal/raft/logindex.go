package raft

import "fmt"

// This file is the one place where a log index (the paper's numbering, D005)
// is turned into a position in Node.log. Everything else asks these helpers,
// so that snapshots (M5) can discard a prefix of the log by moving
// Node.baseIndex, without touching the code that uses the log. See
// DECISIONS.md D024.
//
// Node.log holds a sentinel followed by the entries after it. The sentinel
// stands for the entry at index baseIndex, which the node no longer holds:
// its Term is that entry's term and its Command is unused. Today baseIndex
// is always 0 (nothing discards entries), so the sentinel is the paper's
// "entry 0" with term 0. After a snapshot it will be the last entry the
// snapshot includes (§7: "last included index" and "last included term").
//
// The indices a node can name are therefore:
//
//	index < baseIndex          compacted: not held, and its term is not known
//	index == baseIndex         the sentinel: its term is known, nothing else
//	baseIndex < index <= last  held: term and command are known
//	index > last               not in the log yet
//
// The invariants are baseIndex <= lastApplied <= commitIndex (a snapshot
// covers only applied entries) and len(log) >= 1.

// lastLogIndex returns the index of the last entry in the log, or baseIndex
// if the log holds only the sentinel. The caller must hold n.mu.
func (n *Node) lastLogIndex() int {
	return n.baseIndex + len(n.log) - 1
}

// lastLogTerm returns the term of the last entry in the log, or the
// sentinel's term if it holds only the sentinel. Used by the election
// restriction (§5.4.1). The caller must hold n.mu.
func (n *Node) lastLogTerm() int {
	return n.log[len(n.log)-1].Term
}

// termAt returns the term of the entry at index and true, or 0 and false if
// the log cannot tell: index is below baseIndex (compacted) or above
// lastLogIndex. The sentinel's index answers with the sentinel's term, which
// is how an AppendEntries whose PrevLogIndex is baseIndex is checked
// (§5.3). The caller must hold n.mu.
func (n *Node) termAt(index int) (term int, ok bool) {
	if index < n.baseIndex || index > n.lastLogIndex() {
		return 0, false
	}
	return n.log[index-n.baseIndex].Term, true
}

// mustTermAt is termAt for a caller that has already established that index
// is in range, such as the commit rule reading an index it just counted.
// It panics if it is not, since that is a bug in the caller rather than
// something the network can cause. The caller must hold n.mu.
func (n *Node) mustTermAt(index int) int {
	term, ok := n.termAt(index)
	if !ok {
		panic(fmt.Sprintf("raft: log index %d is outside [%d, %d]", index, n.baseIndex, n.lastLogIndex()))
	}
	return term
}

// commandAt returns the command of the entry at index, which must be after
// the sentinel and at most lastLogIndex; it panics otherwise. The apply loop
// is its only caller, and only reads entries after lastApplied, which is at
// least baseIndex. The caller must hold n.mu.
func (n *Node) commandAt(index int) []byte {
	if index <= n.baseIndex || index > n.lastLogIndex() {
		panic(fmt.Sprintf("raft: log index %d is outside (%d, %d]", index, n.baseIndex, n.lastLogIndex()))
	}
	return n.log[index-n.baseIndex].Command
}

// entriesFrom returns the entries from index to the end of the log: nil if
// index is past the last entry. The slice is the log's own memory with its
// capacity capped at its length, not a copy, so appending to the log never
// writes inside it (sendAppendEntriesTo relies on this; see D012). index
// must be after the sentinel; it panics otherwise. The caller must hold
// n.mu.
func (n *Node) entriesFrom(index int) []LogEntry {
	if index <= n.baseIndex {
		panic(fmt.Sprintf("raft: entries from index %d requested, but the log starts after %d", index, n.baseIndex))
	}
	last := n.lastLogIndex()
	if index > last {
		return nil
	}
	end := last - n.baseIndex + 1
	return n.log[index-n.baseIndex : end : end]
}

// appendToLog adds entries after the last entry. It copies them into the
// log's own memory, so the log never aliases the caller's slice. Whoever
// calls it has already saved the entries through the Persister (D016). The
// caller must hold n.mu.
func (n *Node) appendToLog(entries ...LogEntry) {
	n.log = append(n.log, entries...)
}

// truncateLog deletes the entry at index and every entry after it; index
// must be after the sentinel and at most lastLogIndex, and it panics
// otherwise. The kept prefix is capped at its length, so the next append
// reallocates instead of overwriting the deleted entries in place: a slice
// of the old log held elsewhere, such as the Entries of an AppendEntries a
// deposed leader has in flight, keeps its contents (D011). The caller must
// hold n.mu.
func (n *Node) truncateLog(index int) {
	if index <= n.baseIndex || index > n.lastLogIndex() {
		panic(fmt.Sprintf("raft: cannot truncate at log index %d, outside (%d, %d]", index, n.baseIndex, n.lastLogIndex()))
	}
	keep := index - n.baseIndex
	n.log = n.log[:keep:keep]
}
