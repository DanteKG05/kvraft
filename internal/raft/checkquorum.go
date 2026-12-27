package raft

// This file holds CheckQuorum, the rule that a leader which has not heard
// from a majority of the cluster for an election timeout stops leading
// (§6.2 of Ongaro's dissertation). Without it a leader whose replies are
// all lost stays leader: its heartbeats keep the followers from campaigning,
// and nothing commits although they are a majority that can reach one
// another. See DECISIONS.md D041.

// noteReply records that peer answered one of this leader's requests in its
// own term, now. The caller must hold n.mu, and must have checked that the
// node is the leader of the term the request was sent in and that the reply
// is of that term: a reply from a follower that could not adopt the term
// shows nothing about whether it can hear this leader.
//
// Any such reply counts, a refusal of the entries as much as an acceptance:
// the question is whether the peer is connected, not whether it can store.
func (n *Node) noteReply(peer string) {
	if n.lastReply == nil {
		// A leader that a unit test set up without an election has no
		// record and no heartbeat timer to read it.
		return
	}
	n.lastReply[peer] = n.clock.Now()
}

// hearsFromQuorum reports whether a majority of the cluster, counting this
// node, has answered it within the last election timeout: the peers whose
// last reply is that recent, plus the leader itself. A single-node cluster
// always does. The window is the shortest election timeout a follower waits
// (the one HandlePreVote uses, D040) and several heartbeat intervals long
// (D010), so a peer that is connected answers in it several times, and a
// lost request or reply does not by itself end the leadership. The check runs
// only at heartbeat ticks, so a leader steps down between an election timeout
// and one heartbeat interval more after the last reply it needed. Replies
// are stamped when their handler gets n.mu, so a leader that is paused or
// holds n.mu for an election timeout can find them not yet recorded (D041).
// The caller must hold n.mu and the node must be the leader.
func (n *Node) hearsFromQuorum() bool {
	now := n.clock.Now()
	heard := 1
	for _, p := range n.peers {
		if last, ok := n.lastReply[p]; ok && now.Sub(last) < n.electionTimeout {
			heard++
		}
	}
	return heard >= n.quorum()
}

// stepDownWithoutQuorum makes the leader a follower of its own term, since
// it cannot tell that a majority still follows it. The term and the vote
// stay as they are: the node voted for itself in this term and may not
// vote again in it (§5.2), and nothing was learned about a higher term.
// leaderID is cleared so that /status and the HTTP handlers do not send
// clients to a node that no longer leads. The election timer has been
// running all along (D009), so the node counts towards its next election
// from the moment it steps down, and asks for pre-votes before it raises
// its term (D040). The caller must hold n.mu and the node must be the
// leader.
func (n *Node) stepDownWithoutQuorum() {
	oldRole := n.role
	n.becomeFollower()
	n.leaderID = ""
	n.logger.Warn("stepping down: no reply from a majority within an election timeout",
		"term", n.currentTerm, "role", n.role.String(), "old_role", oldRole.String(),
		"election_timeout", n.electionTimeout.String())
}
