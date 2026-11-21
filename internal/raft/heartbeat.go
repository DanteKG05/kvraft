package raft

import "context"

// This file holds the leader's heartbeats (§5.2): empty AppendEntries RPCs
// sent to every peer as soon as the node wins an election and then every
// heartbeatInterval, so followers keep resetting their election timers
// and do not start elections while the leader is alive. See DECISIONS.md
// D010.
//
// Log replication (#7) will send entries in these same RPCs; until then
// every AppendEntries a leader sends is empty.

// startHeartbeats sends the first round of heartbeats of a new leadership
// and arms the heartbeat timer. It creates leaderCtx, the parent context of
// every heartbeat of this leadership, so stepping down can cancel the ones
// still in flight. The caller must hold n.mu, the node must be running,
// and it must have just become leader.
func (n *Node) startHeartbeats() {
	n.leaderCtx, n.leaderCancel = context.WithCancel(n.ctx)
	// Figure 2 (Leaders): "Upon election: send initial empty
	// AppendEntries RPCs (heartbeat) to each server", so the other
	// candidates of this term learn that they lost.
	n.sendHeartbeats()
	n.armHeartbeatTimer()
}

// stopHeartbeats disarms the heartbeat timer and cancels the heartbeats
// still in flight. It is a no-op if heartbeats are not running (for
// example on a node made leader by a test without an election). The
// caller must hold n.mu.
func (n *Node) stopHeartbeats() {
	if n.stopHeartbeatTimer != nil {
		n.stopHeartbeatTimer()
		n.stopHeartbeatTimer = nil
	}
	if n.leaderCancel != nil {
		n.leaderCancel()
		n.leaderCtx, n.leaderCancel = nil, nil
	}
}

// armHeartbeatTimer schedules the next round of heartbeats in
// heartbeatInterval. Like the election timer, each arm bumps a generation
// so a callback from a replaced timer can tell it is stale. The caller
// must hold n.mu.
func (n *Node) armHeartbeatTimer() {
	n.heartbeatTimerGen++
	gen := n.heartbeatTimerGen
	n.stopHeartbeatTimer = n.clock.AfterFunc(n.heartbeatInterval, func() {
		n.onHeartbeatTimeout(gen)
	})
}

// onHeartbeatTimeout runs when the heartbeat timer armed with generation
// gen fires: a node that is still the running leader sends another round
// and re-arms the timer. It acquires n.mu itself.
func (n *Node) onHeartbeatTimeout(gen uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running() || n.role != Leader || gen != n.heartbeatTimerGen {
		// Stopped, stepped down, or replaced by a newer timer (a later
		// leadership) after this callback was already on its way.
		return
	}
	n.sendHeartbeats()
	n.armHeartbeatTimer()
}

// sendHeartbeats sends one empty AppendEntries to every peer, each on its
// own goroutine, and returns without waiting for the replies, which
// handleHeartbeatReply processes. The caller must hold n.mu and the node
// must be the running leader.
//
// PrevLogIndex and PrevLogTerm describe the entry just before nextIndex,
// as Figure 2 defines them, so the follower's consistency check (receiver
// rule 2) runs against the same position replication (#7) will use.
func (n *Node) sendHeartbeats() {
	for _, peer := range n.peers {
		prev := n.nextIndex[peer] - 1
		args := AppendEntriesArgs{
			Term:         n.currentTerm,
			LeaderID:     n.id,
			PrevLogIndex: prev,
			PrevLogTerm:  n.log[prev].Term,
			LeaderCommit: n.commitIndex,
		}
		ctx := n.leaderCtx
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			// As for RequestVote, the RPC runs without n.mu.
			reply, err := n.transport.AppendEntries(ctx, peer, args)
			n.handleHeartbeatReply(peer, args, reply, err)
		}()
	}
}

// handleHeartbeatReply processes the result of a heartbeat sent with args.
// It acquires n.mu itself.
//
// A newer term in any reply means this node has been deposed and must
// step down (All Servers, §5.1). Anything else in a reply is only about
// the leadership that sent the heartbeat, so it is ignored once that
// leadership is over (the node stepped down, possibly to be elected again
// in a later term). Today nothing else is read; Success matters once the
// leader replicates entries (#7), and that code goes below the guard. A
// failed RPC is not retried: the next heartbeat goes out after
// heartbeatInterval anyway.
func (n *Node) handleHeartbeatReply(peer string, args AppendEntriesArgs, reply AppendEntriesReply, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err != nil {
		n.logger.Debug("heartbeat failed",
			"term", n.currentTerm, "role", n.role.String(), "peer", peer, "args_term", args.Term, "err", err)
		return
	}
	if reply.Term > n.currentTerm {
		if err := n.updateTermAndVote(reply.Term, "", "peer", peer); err != nil {
			n.logger.Error("could not persist higher term from heartbeat reply",
				"term", n.currentTerm, "role", n.role.String(), "peer", peer, "reply_term", reply.Term, "err", err)
		}
		return
	}
	if n.role != Leader || args.Term != n.currentTerm {
		// A reply for an earlier leadership carries nothing more.
		return
	}
	// Replication (#7) reads Success here, below the guard.
}
