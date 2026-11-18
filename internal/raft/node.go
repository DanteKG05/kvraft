package raft

import (
	"errors"
	"fmt"
	"sync"
)

// Node is one member of a Raft cluster. It holds the state listed in
// Figure 2 of the paper; the RPC handlers, election timer, and replication
// logic that change that state arrive in later milestones.
//
// All fields below mu are guarded by mu.
type Node struct {
	// id identifies this node; peers are the IDs of every other node in
	// the cluster (never including id). Both are fixed for the node's
	// lifetime: membership changes (§6) are out of scope.
	id    string
	peers []string

	transport Transport
	sm        StateMachine
	clock     Clock

	mu sync.Mutex

	// role is not part of Figure 2's state table but is implied by §5.1:
	// every node is a follower, candidate, or leader.
	role Role

	// Persistent state on all servers (Figure 2). The paper requires these
	// to be on stable storage before responding to RPCs; until persistence
	// lands (M3) they are kept in memory only.

	// currentTerm is the latest term this node has seen, starting at 0 and
	// increasing monotonically.
	currentTerm int
	// votedFor is the candidate that received this node's vote in
	// currentTerm, or "" if it has not voted.
	votedFor string
	// log holds the log entries. It is 1-indexed like the paper: log[0]
	// is a sentinel entry with Term 0 that is never applied, so the entry
	// at index i is log[i] and a log with no real entries has
	// lastLogIndex 0. The sentinel lets "the entry before index 1" be
	// checked like any other entry in AppendEntries' consistency check
	// (§5.3). See DECISIONS.md D005.
	//
	// Invariant: len(log) >= 1. Code that trims the log (snapshots, M5)
	// must keep a sentinel in place.
	log []LogEntry

	// Volatile state on all servers (Figure 2).

	// commitIndex is the index of the highest log entry known to be
	// committed, starting at 0 and increasing monotonically.
	commitIndex int
	// lastApplied is the index of the highest log entry applied to the
	// state machine, starting at 0 and increasing monotonically.
	// Invariant: lastApplied <= commitIndex.
	lastApplied int

	// Volatile state on leaders (Figure 2). Both maps are nil unless role
	// is Leader and are reinitialized after every election.

	// nextIndex is, for each peer, the index of the next log entry to send
	// to that peer (initialized to the leader's last log index + 1).
	nextIndex map[string]int
	// matchIndex is, for each peer, the index of the highest log entry
	// known to be replicated on that peer (initialized to 0).
	matchIndex map[string]int
}

// NewNode returns a node that starts, like every Raft server, as a follower
// in term 0 with an empty log and no vote cast (§5.2).
//
// id must be non-empty. peers lists every other member of the cluster: it
// may be empty (a single-node cluster) but must not contain id, empty
// strings, or duplicates. transport, sm, and clock must be non-nil (a
// typed nil pointer wrapped in a non-nil interface is not detected). NewNode
// copies peers, so the caller may reuse the slice.
//
// NewNode does not start any goroutines.
func NewNode(id string, peers []string, transport Transport, sm StateMachine, clock Clock) (*Node, error) {
	if id == "" {
		return nil, errors.New("raft: node id must not be empty")
	}
	seen := make(map[string]bool, len(peers))
	for _, p := range peers {
		switch {
		case p == "":
			return nil, errors.New("raft: peer id must not be empty")
		case p == id:
			return nil, fmt.Errorf("raft: peers must not include the node itself (%q)", id)
		case seen[p]:
			return nil, fmt.Errorf("raft: duplicate peer %q", p)
		}
		seen[p] = true
	}
	if transport == nil {
		return nil, errors.New("raft: transport must not be nil")
	}
	if sm == nil {
		return nil, errors.New("raft: state machine must not be nil")
	}
	if clock == nil {
		return nil, errors.New("raft: clock must not be nil")
	}

	return &Node{
		id:        id,
		peers:     append([]string(nil), peers...),
		transport: transport,
		sm:        sm,
		clock:     clock,
		role:      Follower,
		log:       []LogEntry{{Term: 0}}, // sentinel at index 0, see Node.log
	}, nil
}

// Status is a point-in-time snapshot of a node's state, for tests,
// logging, and the HTTP status API.
type Status struct {
	// ID is the node's ID.
	ID string
	// Role is the node's current role.
	Role Role
	// Term is the node's currentTerm.
	Term int
	// VotedFor is the candidate this node voted for in Term, or "" if it
	// has not voted in Term.
	VotedFor string
	// CommitIndex is the highest log index known to be committed.
	CommitIndex int
	// LastApplied is the highest log index applied to the state machine.
	LastApplied int
	// LastLogIndex is the index of the last log entry; 0 if the log holds
	// only the sentinel.
	LastLogIndex int
	// LastLogTerm is the term of the last log entry; 0 if the log holds
	// only the sentinel.
	LastLogTerm int
}

// Status returns a consistent snapshot of the node's state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:           n.id,
		Role:         n.role,
		Term:         n.currentTerm,
		VotedFor:     n.votedFor,
		CommitIndex:  n.commitIndex,
		LastApplied:  n.lastApplied,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
}

// lastLogIndex returns the index of the last entry in the log, or 0 if the
// log holds only the sentinel. The caller must hold n.mu.
func (n *Node) lastLogIndex() int {
	return len(n.log) - 1
}

// lastLogTerm returns the term of the last entry in the log, or 0 if the
// log holds only the sentinel. Used by the election restriction (§5.4.1). The caller must
// hold n.mu.
func (n *Node) lastLogTerm() int {
	return n.log[len(n.log)-1].Term
}
