package raft

import (
	"context"
	"time"
)

// This file holds the election timer, the candidate side of leader
// election (§5.2), and the role transitions they share with the RPC
// receivers. See DECISIONS.md D009.

// election is the state of one election this node started as a
// candidate. Each election gets a new *election, so a vote reply can tell
// whether the election it was sent for is still running: it is if it is
// n.election and the node is still a candidate.
type election struct {
	// term is the term this election is for.
	term int
	// votes counts the votes granted so far, including the node's own.
	votes int
	// pending counts the RequestVote RPCs that have not returned yet.
	pending int
	// cancel cancels the context of this election's RPCs. It is called
	// when a newer election starts, so RPCs to a slow peer do not pile up
	// across elections, and when the last RPC returns, to release the
	// context. Winning or losing does not cancel the RPCs still in flight:
	// a late reply is harmless, and delivering the request still tells
	// that peer about the new term.
	cancel context.CancelFunc
}

// randomElectionTimeout draws an election timeout uniformly from
// [electionTimeout, 2*electionTimeout) (§5.2: "election timeouts are
// chosen randomly from a fixed interval"). The caller must hold n.mu.
func (n *Node) randomElectionTimeout() time.Duration {
	return n.electionTimeout + time.Duration(n.rand.Int64N(int64(n.electionTimeout)))
}

// armElectionTimer cancels the pending election timer, if any, and
// schedules a new one with a fresh random timeout. The caller must hold
// n.mu and the node must be running.
func (n *Node) armElectionTimer() {
	if n.stopElectionTimer != nil {
		n.stopElectionTimer()
	}
	n.electionTimerGen++
	gen := n.electionTimerGen
	n.stopElectionTimer = n.clock.AfterFunc(n.randomElectionTimeout(), func() {
		n.onElectionTimeout(gen)
	})
}

// resetElectionTimer restarts the election timer if the node is running,
// and does nothing otherwise, so the RPC handlers can call it on a node
// that was never started (as unit tests do). The caller must hold n.mu.
func (n *Node) resetElectionTimer() {
	if n.running() {
		n.armElectionTimer()
	}
}

// onElectionTimeout runs when the election timer armed with generation gen
// fires. It acquires n.mu itself.
//
// The timer keeps running in every role. A follower or candidate starts a
// new election (Figure 2, Followers and Candidates rules), after the PreVote
// round of D040. A leader does not time out: it only re-arms the timer, so
// that if it later steps down it is already counting towards its next
// election. Heartbeats have a timer of their own (heartbeat.go) and leave
// this one as it is.
func (n *Node) onElectionTimeout(gen uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running() || gen != n.electionTimerGen {
		// Stopped, or the timer was re-armed after this callback was
		// already on its way; the newer timer is the one that counts.
		return
	}
	if n.role == Leader {
		n.armElectionTimer()
		return
	}
	// A node that has not heard from a leader first asks whether a majority
	// would vote for it, and raises its term only if so (prevote.go).
	n.startPreVote()
}

// startElection makes the node a candidate in a new term and asks every
// peer for its vote (§5.2): increment currentTerm, vote for self, reset the
// election timer, send RequestVote RPCs to all other servers in parallel.
// The replies are counted by handleVoteReply. The caller must hold n.mu
// and the node must be running.
//
// If the new term and self-vote cannot be saved, the node stays as it is
// and tries again at its next timeout: campaigning in a term it might
// forget after a crash could let it vote twice in that term (DECISIONS.md
// D008).
func (n *Node) startElection() {
	term := n.currentTerm + 1
	if err := n.setTermAndVote(term, n.id); err != nil {
		n.logger.Error("cannot start election: could not persist term and vote",
			"term", n.currentTerm, "role", n.role.String(), "err", err)
		n.armElectionTimer()
		return
	}
	if n.election != nil {
		n.election.cancel() // superseded
	}
	n.role = Candidate
	n.armElectionTimer()
	ctx, cancel := context.WithCancel(n.ctx)
	e := &election{term: term, votes: 1, pending: len(n.peers), cancel: cancel}
	n.election = e
	n.logger.Info("starting election", "term", n.currentTerm, "role", n.role.String())

	if e.votes >= n.quorum() {
		// A single-node cluster: the node's own vote is a majority, and
		// there are no RPCs to send.
		cancel()
		n.becomeLeader()
		return
	}

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	for _, peer := range n.peers {
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			// The RPC runs without n.mu: the transport may call into the
			// peer synchronously, and the peer's reply can take a while.
			reply, err := n.transport.RequestVote(ctx, peer, args)
			n.handleVoteReply(e, peer, reply, err)
		}()
	}
}

// handleVoteReply processes the result of a RequestVote sent for election
// e. It acquires n.mu itself.
//
// A failed RPC is not retried within the election: if too few votes
// arrive, the election timer fires again and the next election asks every
// peer again (DECISIONS.md D009).
func (n *Node) handleVoteReply(e *election, peer string, reply RequestVoteReply, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if e.pending--; e.pending == 0 {
		e.cancel()
	}
	if err != nil {
		n.logger.Debug("RequestVote failed",
			"term", n.currentTerm, "role", n.role.String(), "peer", peer, "election_term", e.term, "err", err)
		return
	}

	// All Servers (§5.1): a reply carrying a newer term means this node is
	// out of date, whatever election the reply belongs to.
	if reply.Term > n.currentTerm {
		if err := n.updateTermAndVote(reply.Term, "", "peer", peer); err != nil {
			n.logger.Error("could not persist higher term from vote reply",
				"term", n.currentTerm, "role", n.role.String(), "peer", peer, "reply_term", reply.Term, "err", err)
		}
		return
	}

	// A reply for an election that is over (won, lost, or replaced by a
	// newer one) must not count towards the current one. Nor may a reply
	// that arrives after Stop: a stopped node must not become leader, since
	// a leader starts heartbeat goroutines and Stop has stopped waiting for
	// new ones.
	if !n.running() || n.role != Candidate || n.election != e || !reply.VoteGranted {
		return
	}
	e.votes++
	if e.votes >= n.quorum() {
		n.becomeLeader()
	}
}

// quorum returns the number of votes that is a majority of the cluster
// (§5.2), counting this node.
func (n *Node) quorum() int {
	return (len(n.peers)+1)/2 + 1
}

// becomeFollower makes the node a follower and drops the leader-only
// state, keeping the invariant that nextIndex, matchIndex, snapshotSends,
// appendInFlight and lastReply are nil unless the node is leader (see Node).
// A leader stops sending heartbeats and cancels the ones in flight. An
// election in progress stops
// counting votes, because replies only count while the node is a
// candidate; its RPCs still in flight are left to finish, not cancelled
// (DECISIONS.md D009). It does not touch the term or vote; see
// updateTermAndVote. The caller must hold n.mu.
func (n *Node) becomeFollower() {
	n.stopHeartbeats()
	n.role = Follower
	n.nextIndex = nil
	n.matchIndex = nil
	n.snapshotSends = nil
	n.appendInFlight = nil
	n.lastReply = nil
}

// becomeLeader makes the candidate the leader of its current term after it
// won a majority of votes (§5.2), and initializes the leader state of
// Figure 2: nextIndex to the leader's last log index + 1 and matchIndex to
// 0 for every peer. It then appends a no-op entry of the new term (§8, see
// appendNoOp) and starts sending the first round of AppendEntries
// immediately (Figure 2, Leaders), which therefore carries that entry. The
// caller must hold n.mu and the node must be running.
//
// If the no-op cannot be saved the node does not become leader: it stays a
// candidate with the votes it has, as if the election had not been won yet,
// and the next election timeout, or a further granted vote reply, tries
// again. A leader that cannot store its own entries could not commit
// anything in its term anyway.
func (n *Node) becomeLeader() {
	next := n.lastLogIndex() + 1 // the no-op's index: the first entry each peer is missing
	if err := n.appendNoOp(); err != nil {
		n.logger.Error("won election but could not persist the no-op entry, not becoming leader",
			"term", n.currentTerm, "role", n.role.String(), "index", next, "err", err)
		return
	}
	n.role = Leader
	n.leaderID = n.id
	if n.preElection != nil {
		// A leader asks no one for votes; the replies of a round that was
		// still outstanding must not start another election.
		n.preElection.cancel()
		n.preElection = nil
	}
	n.nextIndex = make(map[string]int, len(n.peers))
	n.matchIndex = make(map[string]int, len(n.peers))
	n.snapshotSends = make(map[string]snapshotSend, len(n.peers))
	n.appendInFlight = make(map[string]bool, len(n.peers))
	n.lastReply = make(map[string]time.Time, len(n.peers))
	now := n.clock.Now()
	for _, p := range n.peers {
		// The votes just counted show that a majority was reachable a moment
		// ago, so each peer starts with a full election timeout in which to
		// answer the first heartbeats (checkquorum.go).
		n.lastReply[p] = now
		// Set to the no-op's index, so the first AppendEntries to each peer
		// carries it, after the repair of the peer's log if it needs one.
		n.nextIndex[p] = next
		n.matchIndex[p] = 0
	}
	attrs := []any{"term", n.currentTerm, "role", n.role.String(), "noop_index", next}
	if n.election != nil {
		attrs = append(attrs, "votes", n.election.votes)
	}
	n.logger.Info("won election", attrs...)
	// A single-node cluster commits the no-op here, with no peer to ask.
	n.advanceCommitIndex()
	n.startHeartbeats()
}

// appendNoOp saves an empty entry of the current term through the Persister
// and then appends it to the log, in the order D016 requires for any entry
// the node creates: the leader's own copy counts towards the majority, so
// it must survive a crash before any AppendEntries carries it. On error
// nothing has changed. The caller must hold n.mu.
func (n *Node) appendNoOp() error {
	noop := LogEntry{Term: n.currentTerm}
	if err := n.persister.AppendEntries(n.lastLogIndex()+1, []LogEntry{noop}); err != nil {
		return err
	}
	n.appendToLog(noop)
	return nil
}
