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

// Start arms the node's election timer. From then on, a node that is not
// the leader and hears nothing that resets its timer for a randomized
// election timeout starts an election (§5.2).
//
// Start must be called at most once; it panics on a second call or after
// Stop. A stopped node cannot be restarted: build a new Node over the same
// Persister instead, as a restarted process would.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.started {
		panic("raft: Start called on a node that was already started")
	}
	n.started = true
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.armElectionTimer()
	n.logger.Info("started", "term", n.currentTerm, "role", n.role.String())
}

// Stop stops the election timer, cancels the RPCs the node has in flight,
// and waits for the goroutines sending them to return. After Stop the node
// starts no more elections, but it keeps its state and still answers
// RPCs, so a test can inspect it. Stop is idempotent and does nothing on a
// node that was never started.
func (n *Node) Stop() {
	n.mu.Lock()
	if !n.started || n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	n.stopElectionTimer()
	n.stopElectionTimer = nil
	n.cancel() // also cancels every election's RPCs
	n.logger.Info("stopped", "term", n.currentTerm, "role", n.role.String())
	n.mu.Unlock()

	// Every wg.Add happens with mu held and only while the node is not
	// stopped, so no Add can race with this Wait.
	n.wg.Wait()
}

// running reports whether Start has been called and Stop has not. The
// caller must hold n.mu.
func (n *Node) running() bool {
	return n.started && !n.stopped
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
// new election (Figure 2, Followers and Candidates rules). A leader does
// not time out: it only re-arms the timer, so that if it later steps down
// it is already counting towards its next election.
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
	n.startElection()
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
		oldTerm, oldRole := n.currentTerm, n.role
		if err := n.setTermAndVote(reply.Term, ""); err != nil {
			n.logger.Error("could not persist higher term from vote reply",
				"term", n.currentTerm, "role", n.role.String(), "peer", peer, "reply_term", reply.Term, "err", err)
			return
		}
		n.becomeFollower()
		n.logger.Info("adopted higher term",
			"term", n.currentTerm, "role", n.role.String(),
			"old_term", oldTerm, "old_role", oldRole.String(), "peer", peer)
		return
	}

	// A reply for an election that is over (won, lost, or replaced by a
	// newer one) must not count towards the current one.
	if n.role != Candidate || n.election != e || !reply.VoteGranted {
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
// state, keeping the invariant that nextIndex and matchIndex are nil
// unless the node is leader (see Node). An election in progress ends,
// since its replies only count while the node is a candidate. It does not
// touch the term or vote; see setTermAndVote. The caller must hold n.mu.
func (n *Node) becomeFollower() {
	n.role = Follower
	n.nextIndex = nil
	n.matchIndex = nil
}

// becomeLeader makes the candidate the leader of its current term after it
// won a majority of votes (§5.2), and initializes the leader state of
// Figure 2: nextIndex to the leader's last log index + 1 and matchIndex to
// 0 for every peer. The caller must hold n.mu.
//
// Figure 2 (Leaders) also says to send an initial empty AppendEntries to
// every peer so they learn of the new leader; heartbeats arrive with #5.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.nextIndex = make(map[string]int, len(n.peers))
	n.matchIndex = make(map[string]int, len(n.peers))
	for _, p := range n.peers {
		n.nextIndex[p] = n.lastLogIndex() + 1
		n.matchIndex[p] = 0
	}
	n.logger.Info("won election", "term", n.currentTerm, "role", n.role.String(), "votes", n.election.votes)
}
