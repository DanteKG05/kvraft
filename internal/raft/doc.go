// Package raft implements the Raft consensus algorithm as described in
// "In Search of an Understandable Consensus Algorithm (Extended Version)"
// by Diego Ongaro and John Ousterhout (2014). Section references such as
// §5.3 point into that paper; "Figure 2" is its one-page summary of the
// protocol, and the names in this package (currentTerm, votedFor, log,
// commitIndex, lastApplied, nextIndex, matchIndex) follow it on purpose so
// the code can be read side by side with the paper.
//
// Why from scratch: the point of this project is to understand and explain
// consensus, so the algorithm is implemented directly rather than wrapped
// (see DECISIONS.md D001).
//
// Why the interfaces live here: a Node depends on four things it does not
// own, a Transport to reach peers, a StateMachine to apply committed
// commands to, a Clock for timeouts, and a Persister that keeps its term,
// vote, log and snapshot across restarts. Each is declared in this package,
// next to the code that consumes it, so implementations (for example
// internal/transport) can import raft's message types without creating an
// import cycle (see DECISIONS.md D004 and, for the Persister, D008 and
// D016).
//
// A node receives these dependencies, and any optional ones such as its
// logger, its election timeout and its source of randomness, through
// Config: it is the one place that lists what a node needs and which
// defaults apply (see DECISIONS.md D007).
//
// Lifecycle: NewNode builds a passive node that only answers RPCs. Start
// arms its election timer; from then on the node starts an election
// whenever it hears nothing for a randomized timeout (§5.2), after asking its
// peers whether they would vote for it and hearing a majority say yes
// (Pre-Vote, §9.6 of Ongaro's dissertation, DECISIONS.md D040), so that a node
// that is cut off does not raise its term and depose a leader that works. A
// node that wins an election sends heartbeats (empty AppendEntries) to every
// peer at a fixed interval shorter than that timeout, which keeps the
// followers from starting elections of their own while it is alive (§5.2).
// A leader that has had no reply from a majority for an election timeout
// steps down (CheckQuorum, §6.2 of the dissertation, DECISIONS.md D041), so
// that a leader whose replies are all lost, which would otherwise hold off
// the followers' elections for good, gives way to one that can commit.
// The leader appends a no-op entry of its own term at once (an empty command
// that the state machine is given and ignores), and its first round of
// AppendEntries carries it, so that everything before it commits within a
// round trip (§8, DECISIONS.md D018). It
// accepts commands through Propose, sends each peer the entries it is
// missing, and commits an entry once a majority stores it, if it is
// from the leader's own term (§5.3, §5.4.2). Every node, leader or
// follower, applies committed entries to its StateMachine in log order on
// a goroutine of its own, and WaitApplied tells a caller of Propose when
// its command has taken effect or was replaced by another leader's (§5.3,
// DECISIONS.md D014). A caller that wants to read the state machine calls
// ReadBarrier first, which sends a no-op through the log so that a read
// cannot miss a write committed before it (§8, DECISIONS.md D021). With a
// SnapshotThreshold, every node also saves a snapshot of its state machine
// every so many entries and discards the log entries it covers, except the
// last SnapshotThreshold of them, and a restarted node resumes from the snapshot (§7, DECISIONS.md
// D027, D030). A leader sends its snapshot with InstallSnapshot to a peer that
// needs entries it has discarded (sendsnapshot.go), and a follower that
// receives one replaces its log and state with it, unless it already has the
// entries it covers (D029). Stop
// disarms the timers, stops the apply loop and waits for the node's
// outstanding RPCs (DECISIONS.md D009, D010, D012).
package raft
