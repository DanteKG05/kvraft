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
// its Term is that entry's term and its Command is unused. Until a node
// discards entries, baseIndex is 0 and the sentinel is the paper's "entry 0"
// with term 0. Afterwards it is the last entry discarded, or the last one of a
// snapshot that replaced the log (D028, D029). A snapshot covers it either
// way, though it may reach further (snapshot.go).
//
// The indices a node can name are therefore:
//
//	index < baseIndex          compacted: not held; at most committedTermAt knows its term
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

// termRun is a run of discarded entries of one term: it starts at index first
// and ends where the next run starts, or at baseIndex. Term 0, which no entry
// has, marks a run whose terms are not known (replaceLog).
type termRun struct {
	first, term int
}

// rememberTerms records, for committedTermAt, the terms of the entries after
// baseIndex up to and including through, which the log is about to discard. The caller must
// hold n.mu.
func (n *Node) rememberTerms(through int) {
	for i := n.baseIndex + 1; i <= through; i++ {
		n.rememberTerm(i, n.mustTermAt(i))
	}
}

// rememberTerm records that the discarded entries from index on have term,
// until a later call says otherwise. The caller must hold n.mu.
func (n *Node) rememberTerm(index, term int) {
	if len(n.discarded) == 0 || n.discarded[len(n.discarded)-1].term != term {
		n.discarded = append(n.discarded, termRun{first: index, term: term})
	}
}

// replaceLog empties the log and makes (index, term), the last entry of a
// received snapshot, its sentinel. index must be above commitIndex. The
// terms of the committed entries the log held are remembered. Those of the
// later indices below index are not known: the node may have held other
// entries there than the committed ones, or none. The caller has already
// replaced the Persister's log, and must hold n.mu.
func (n *Node) replaceLog(index, term int) {
	n.rememberTerms(n.commitIndex)
	if next := n.commitIndex + 1; next < index {
		n.rememberTerm(next, 0)
	}
	// The sentinel's own term is needed once a later compaction moves past it.
	n.rememberTerm(index, term)
	n.log = []LogEntry{{Term: term}}
	n.baseIndex = index
}

// discardLogPrefix removes the entries up to and including index, which must
// be after the sentinel and at most lastLogIndex, and makes the entry at
// index the sentinel. The rest moves to a new array, so the memory is freed
// and a slice of the old log held elsewhere keeps its contents (D011). The
// discarded terms are remembered for committedTermAt. The caller has already
// compacted the Persister's log, and must hold n.mu.
func (n *Node) discardLogPrefix(index int) {
	n.rememberTerms(index)
	rest := n.entriesFrom(index + 1)
	log := make([]LogEntry, 1, 1+len(rest))
	log[0] = LogEntry{Term: n.mustTermAt(index)}
	n.log = append(log, rest...)
	n.baseIndex = index
}

// committedTermAt is termAt for a committed index that may have been discarded:
// it also answers for entries the log no longer holds. It returns false for an
// entry discarded before the node was built, and for one that a received
// snapshot covered before the node knew it was committed (replaceLog). The
// term of a committed entry never changes. The caller must hold n.mu.
func (n *Node) committedTermAt(index int) (term int, ok bool) {
	if index >= n.baseIndex {
		return n.termAt(index)
	}
	for i := len(n.discarded) - 1; i >= 0; i-- {
		if run := n.discarded[i]; run.first <= index {
			return run.term, run.term != 0
		}
	}
	return 0, false
}
