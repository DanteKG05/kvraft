package raft

import (
	"bytes"
	"context"
	"slices"
)

// This file holds the leader side of log replication (§5.3, §5.4.2):
// Propose appends a client command to the leader's log, every
// AppendEntries the leader sends carries the entries a peer is missing,
// and the replies move nextIndex and matchIndex and, through them,
// commitIndex. The timer that sends a round to every peer is in
// heartbeat.go. At most one AppendEntries to a peer is outstanding, D043. See
// DECISIONS.md D012.

// Propose appends command to the log if this node is the running leader,
// and starts replicating it to every peer at once rather than at the next
// heartbeat (Figure 2, Leaders: "If command received from client: append
// entry to local log"). It returns the index and term the entry was
// given, and ok true. On a node that is not the running leader (a
// follower, a candidate, or a stopped node) it changes nothing and
// returns ok false.
//
// ok true does not mean the command will be committed: the leader may be
// deposed before a majority stores the entry, and a later leader may then
// overwrite it (§5.4.2). The entry committed if commitIndex reaches index
// while the entry at index still has term; WaitApplied(ctx, index, term)
// waits for that and for the entry to be applied, and reports a replaced
// entry as ErrEntryReplaced. In a single-node cluster the entry is
// committed before Propose returns.
//
// The entry is saved through the Persister before it joins the log and before
// any AppendEntries carries it: the leader's own copy counts towards the
// majority (advanceCommitIndex), so it must survive a crash first. If the
// save fails Propose changes nothing and returns ok false, exactly as on a
// node that is not the leader (DECISIONS.md D016).
//
// An empty command is a no-op: the state machine executes nothing for it.
// ReadBarrier proposes one (D021); other callers have no reason to.
//
// Propose copies command, so the caller may reuse it. Propose is safe for
// concurrent use.
func (n *Node) Propose(command []byte) (index, term int, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running() || n.role != Leader {
		return 0, 0, false
	}
	entry := LogEntry{Term: n.currentTerm, Command: bytes.Clone(command)}
	if err := n.persister.AppendEntries(n.lastLogIndex()+1, []LogEntry{entry}); err != nil {
		n.logger.Error("rejecting proposal: could not persist entry",
			"term", n.currentTerm, "role", n.role.String(), "index", n.lastLogIndex()+1, "err", err)
		return 0, 0, false
	}
	n.appendToLog(entry)
	index, term = n.lastLogIndex(), n.currentTerm
	n.logger.Debug("proposed entry", "term", n.currentTerm, "role", n.role.String(), "index", index)
	// The leader's own copy counts towards a majority, so in a single-node
	// cluster this commits the entry.
	n.advanceCommitIndex()
	n.sendAppendEntries()
	return index, term, true
}

// sendAppendEntries sends one AppendEntries to every peer that has none
// outstanding (D043). The heartbeat timer calls it every heartbeatInterval
// and Propose calls it for every new entry. The caller must hold n.mu and the
// node must be the running leader.
func (n *Node) sendAppendEntries() {
	for _, peer := range n.peers {
		n.sendAppendEntriesTo(peer)
	}
}

// sendAppendEntriesTo sends peer the entries from nextIndex[peer] to the
// end of the log, after the entry at nextIndex[peer]-1 (Figure 2,
// Leaders: "If last log index >= nextIndex for a follower: send
// AppendEntries RPC with log entries starting at nextIndex"). A peer that
// is up to date gets no entries, which makes the request a heartbeat
// (§5.2). The RPC runs on its own goroutine, counted in n.wg, under a
// context derived from leaderCtx, and handleAppendEntriesReply processes
// the reply. The caller must hold n.mu and the node must be the running
// leader.
//
// At most one AppendEntries to a peer is outstanding (D043). If one is, this
// sends nothing: the request would carry the same entries again, and a peer
// whose RPCs hang would otherwise collect another goroutine every heartbeat
// interval. Whatever the outstanding request did not cover is sent when its
// reply is processed (handleAppendEntriesReply). A request that has not been
// answered after an election timeout is cancelled, so a peer whose RPC never
// returns is tried again.
//
// A peer whose nextIndex is at or below baseIndex needs entries this log has
// discarded, so it is sent the snapshot instead (§7, sendSnapshotTo), which has
// its own limit. Until the snapshot is in, and so that the peer keeps hearing
// from this leader meanwhile, the request is a heartbeat after the entry at
// baseIndex, which the sentinel still describes: a peer that has it answers
// like any other peer, and one that does not refuses, which leaves nextIndex
// where it is.
//
// Entries is a slice of the leader's own log, not a copy: the transport
// copies it (see Transport), and the slice stays valid because a leader
// only appends to its log, and appending never writes inside the slice,
// whose capacity is capped at its length. If the node steps down and a
// new leader later truncates its log, the truncation reallocates
// (mergeEntries), so the request still carries what it was built with
// (DECISIONS.md D011).
func (n *Node) sendAppendEntriesTo(peer string) {
	next := n.nextIndex[peer]
	if next <= n.baseIndex {
		// Before the check below on purpose: the snapshot has its own limit
		// (D030), and a request that hangs for an election timeout must not hold
		// it up (TestSnapshotIsSentWhileAHeartbeatIsOutstanding).
		n.sendSnapshotTo(peer)
	}
	if n.appendInFlight[peer] {
		return
	}
	prev := next - 1 // the entry the request follows on from
	var entries []LogEntry
	if next <= n.baseIndex {
		prev = n.baseIndex // a heartbeat after the base, not a retry of nextIndex
	} else {
		entries = n.entriesFrom(next)
	}
	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prev,
		PrevLogTerm:  n.mustTermAt(prev), // prev >= baseIndex, and prev <= lastLogIndex
		LeaderCommit: n.commitIndex,
		Entries:      entries,
	}
	ctx, cancel := context.WithCancel(n.leaderCtx)
	// electionTimeout is the shortest a follower waits, the bound D041's quorum
	// check uses too, deliberately not a randomized timeout.
	stopTimeout := n.clock.AfterFunc(n.electionTimeout, cancel)
	n.appendInFlight[peer] = true
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		// As for RequestVote, the RPC runs without n.mu.
		reply, err := n.transport.AppendEntries(ctx, peer, args)
		stopTimeout()
		cancel()
		n.handleAppendEntriesReply(peer, args, reply, err)
	}()
}

// handleAppendEntriesReply processes the result of an AppendEntries sent
// with args. It acquires n.mu itself.
//
// A newer term in any reply means this node has been deposed and must
// step down (All Servers, §5.1). Anything else in a reply is only about
// the leadership that sent the request, so it is ignored once that
// leadership is over (the node stepped down, possibly to be elected again
// in a later term), and so is a reply with a lower term, which a follower
// sends when it could not save the leader's term (HandleAppendEntries).
//
// With one request outstanding per peer (D043) the replies of one leadership
// arrive in the order of the requests, but a reply can still be late (after a
// snapshot moved nextIndex) or from an earlier leadership. So a success only
// ever raises matchIndex and nextIndex, and a failure only counts if it
// answers a request sent at the peer's current nextIndex:
//
//   - Success: the peer holds the leader's log up to PrevLogIndex +
//     len(Entries) (D011), which becomes its matchIndex if that is higher,
//     with nextIndex just after it. commitIndex may then advance.
//   - Failure: the peer's log does not contain the entry at PrevLogIndex
//     (receiver rule 2), so nextIndex steps back by one (Figure 2,
//     Leaders: "If AppendEntries fails because of log inconsistency:
//     decrement nextIndex and retry"), never to or below matchIndex. The
//     retry goes out at once, so a peer that is k entries behind catches up
//     in k round trips instead of k heartbeat intervals. Past baseIndex the
//     peer needs the snapshot, and the retry sends it (sendAppendEntriesTo).
//
// A failed RPC is not retried here, since an unreachable peer would be asked
// again at once, as fast as the transport fails: the next heartbeat or Propose
// sends the same entries again. After a success that leaves entries unsent
// they go out at once.
func (n *Node) handleAppendEntriesReply(peer string, args AppendEntriesArgs, reply AppendEntriesReply, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role == Leader && args.Term == n.currentTerm {
		// The request is answered or failed, so the next one may go. The map
		// belongs to one leadership, and a node leads a term at most once, so
		// this clears the flag only of the request it belongs to.
		delete(n.appendInFlight, peer)
	}
	if err != nil {
		n.logger.Debug("AppendEntries failed",
			"term", n.currentTerm, "role", n.role.String(), "peer", peer, "args_term", args.Term, "err", err)
		return
	}
	if reply.Term > n.currentTerm {
		if err := n.updateTermAndVote(reply.Term, "", "peer", peer); err != nil {
			n.logger.Error("could not persist higher term from AppendEntries reply",
				"term", n.currentTerm, "role", n.role.String(), "peer", peer, "reply_term", reply.Term, "err", err)
		}
		return
	}
	if n.role != Leader || args.Term != n.currentTerm || reply.Term != n.currentTerm {
		// A reply for an earlier leadership, or from a follower that could
		// not adopt this term, carries nothing more.
		return
	}
	// The peer got the request and answered in this term, whatever it
	// thought of the entries (checkquorum.go).
	n.noteReply(peer)

	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		if match+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = match + 1
		}
		n.advanceCommitIndex()
		if n.running() && n.nextIndex[peer] <= n.lastLogIndex() {
			// Entries were appended while this request was out; Propose sent
			// none to this peer (D043), so send them now rather than at the
			// next heartbeat.
			n.sendAppendEntriesTo(peer)
		}
		return
	}

	if args.PrevLogIndex+1 != n.nextIndex[peer] {
		// nextIndex has moved since this request was sent: a snapshot
		// installed meanwhile (the heartbeat after the base can be outstanding
		// when it is), or a success moved it on. That event tried to send the
		// entries from the new nextIndex, but this request was outstanding and
		// it sent nothing (D043), so send them now. A nextIndex at or below
		// the base is no such case, and sending would only repeat the
		// heartbeat after the base that was just refused
		// (TestRefusalAfterNextIndexMovedSendsFromTheNewOne,
		// TestRefusalWithNextIndexAtTheBaseSendsNothing).
		if n.running() && n.nextIndex[peer] > n.baseIndex && n.nextIndex[peer] <= n.lastLogIndex() {
			n.sendAppendEntriesTo(peer)
		}
		return
	}
	// matchIndex+1 matters only for a follower that refuses to delete a
	// committed entry (D011): it stops the leader from probing below what
	// the peer already holds. A refusal of the request at PrevLogIndex
	// baseIndex puts nextIndex at baseIndex, which means the peer needs the
	// snapshot (D030). The heartbeat sent after the base while nextIndex is
	// at or below baseIndex also has PrevLogIndex baseIndex, but its refusal
	// was dropped by the check above, since PrevLogIndex+1 is not nextIndex.
	next := max(args.PrevLogIndex, n.matchIndex[peer]+1)
	if next == n.nextIndex[peer] {
		return
	}
	n.nextIndex[peer] = next
	n.logger.Debug("AppendEntries rejected: log does not match, stepping back",
		"term", n.currentTerm, "role", n.role.String(), "peer", peer, "next_index", next)
	if n.running() {
		n.sendAppendEntriesTo(peer)
	}
}

// advanceCommitIndex sets commitIndex to the highest index stored on a
// majority of the cluster, counting the leader itself, if the entry there
// is from the leader's current term (Figure 2, Leaders: "If there exists
// an N such that N > commitIndex, a majority of matchIndex[i] >= N, and
// log[N].term == currentTerm: set commitIndex = N", §5.3, §5.4.2).
//
// The term check is what Figure 8 of the paper is about: an entry from an
// earlier term can be on a majority and still be overwritten by a later
// leader, so a leader never commits one by counting replicas. It becomes
// committed only indirectly, once an entry of the current term after it
// is on a majority (Log Matching, §5.3). Looking only at the majority
// index is enough: every entry below it has a term at most its term, so
// if that entry is from an earlier term, none below it is from the
// current one.
//
// It is called whenever matchIndex or the leader's own log changes. The
// caller must hold n.mu and the node must be leader.
func (n *Node) advanceCommitIndex() {
	// The leader holds its whole log, so its own match is its last index.
	matches := make([]int, 0, len(n.peers)+1)
	matches = append(matches, n.lastLogIndex())
	for _, p := range n.peers {
		matches = append(matches, n.matchIndex[p])
	}
	// After sorting in descending order, the quorum-th value is the
	// highest index that at least a quorum of nodes hold.
	slices.Sort(matches)
	slices.Reverse(matches)
	majority := matches[n.quorum()-1]
	if majority <= n.commitIndex || n.mustTermAt(majority) != n.currentTerm {
		return
	}
	n.setCommitIndex(majority)
	n.logger.Debug("advanced commit index",
		"term", n.currentTerm, "role", n.role.String(), "commit_index", n.commitIndex)
}
