package raft

import "context"

// This file holds the leader's heartbeat timer (§5.2): a round of
// AppendEntries RPCs goes to every peer as soon as the node wins an
// election and then every heartbeatInterval, so followers keep resetting
// their election timers and do not start elections while the leader is
// alive. See DECISIONS.md D010.
//
// A round is built by sendAppendEntries (replication.go): a peer that is
// up to date gets an empty request, a heartbeat in the paper's sense, and
// a peer that is behind gets the entries it is missing (D012). A peer that
// still has a request outstanding gets none (D043).

// startHeartbeats sends the first round of AppendEntries of a new leadership
// and arms the heartbeat timer. It creates leaderCtx, the parent context of
// every AppendEntries of this leadership (heartbeats, replication and
// back-off retries alike), so stepping down can cancel the ones still in
// flight. The caller must hold n.mu, the node must be running,
// and it must have just become leader.
func (n *Node) startHeartbeats() {
	n.leaderCtx, n.leaderCancel = context.WithCancel(n.ctx)
	// Figure 2 (Leaders): "Upon election: send initial empty
	// AppendEntries RPCs (heartbeat) to each server", so the other
	// candidates of this term learn that they lost. nextIndex starts at the
	// no-op that becomeLeader appended, so this first round carries it
	// (§8) and the leader learns within one round trip whether it can
	// commit everything before it.
	n.sendAppendEntries()
	n.armHeartbeatTimer()
}

// stopHeartbeats disarms the heartbeat timer and cancels every
// AppendEntries of this leadership still in flight. It is a no-op if heartbeats are not running (for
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
// gen fires: a node that is still the running leader checks that a majority
// has answered it lately (checkquorum.go), and if so sends another round and
// re-arms the timer. It acquires n.mu itself.
func (n *Node) onHeartbeatTimeout(gen uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running() || n.role != Leader || gen != n.heartbeatTimerGen {
		// Stopped, stepped down, or replaced by a newer timer (a later
		// leadership) after this callback was already on its way.
		return
	}
	if !n.hearsFromQuorum() {
		n.stepDownWithoutQuorum()
		return
	}
	n.sendAppendEntries()
	n.armHeartbeatTimer()
}
