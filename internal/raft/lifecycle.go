package raft

import "context"

// This file holds the node's lifecycle: Start arms its timers and starts
// the apply loop, and Stop disarms the timers and waits for the node's
// goroutines. The timers themselves live with the rules that use them (the
// election timer in election.go, the leader's heartbeat timer in
// heartbeat.go); the apply loop is in apply.go.

// Start arms the node's election timer and starts the apply loop. From
// then on, a node that is not the leader and hears nothing that resets its
// timer for a randomized election timeout starts an election (§5.2), and
// committed entries are applied to the state machine.
//
// Start panics if the node has already been started, even if it has since
// been stopped. A stopped node cannot be restarted: build a new Node over
// the same Persister instead, as a restarted process would.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.started {
		panic("raft: Start called on a node that was already started")
	}
	n.started = true
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.armElectionTimer()
	n.applyWG.Add(1)
	go n.applyLoop()
	n.logger.Info("started", "term", n.currentTerm, "role", n.role.String())
}

// Stop stops the election and heartbeat timers, cancels the RPCs the node
// has in flight, and waits for the goroutines sending them to return. It
// also stops the apply loop, letting an Apply call that is running finish,
// and the snapshot that follows it if one is due.
// After Stop the node starts no more elections, sends no more heartbeats
// and applies no more entries, but it keeps its state (a leader keeps its
// role) and still answers RPCs, so a test can inspect it. Stop is
// idempotent and does nothing on a node that was never started.
func (n *Node) Stop() {
	n.mu.Lock()
	if !n.started || n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	n.stopElectionTimer()
	n.stopElectionTimer = nil
	n.stopHeartbeats()
	n.cancel() // also cancels every election's RPCs and every heartbeat
	// Wake the apply loop, which then sees stopped and returns, and every
	// WaitApplied, which returns ErrStopped.
	n.notifyProgress()
	n.logger.Info("stopped", "term", n.currentTerm, "role", n.role.String())
	n.mu.Unlock()

	// Every wg.Add happens with mu held and only while the node is not
	// stopped, so no Add can race with this Wait.
	n.wg.Wait()
	n.applyWG.Wait()
}

// running reports whether Start has been called and Stop has not. The
// caller must hold n.mu.
func (n *Node) running() bool {
	return n.started && !n.stopped
}
