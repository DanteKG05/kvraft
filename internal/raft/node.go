package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Transport sends RPCs to other nodes in the cluster. Implementations live
// outside this package (an in-memory, partitionable one for tests and a
// network one for real clusters).
//
// An error means the RPC did not complete (peer unreachable, message
// dropped, ctx cancelled); it says nothing about whether the peer granted a
// vote or accepted entries. Raft tolerates lost RPCs by retrying (§5.1).
type Transport interface {
	// RequestVote sends a RequestVote RPC to peer (§5.2).
	RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)
	// AppendEntries sends an AppendEntries RPC to peer (§5.3).
	AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// StateMachine is the deterministic service that Raft replicates, in this
// project the key-value store. Raft calls Apply once per committed entry,
// in log order, on every node (§5.3: "apply log[lastApplied] to state
// machine").
type StateMachine interface {
	// Apply executes one committed command. It must be deterministic:
	// every replica applies the same commands in the same order and must
	// end in the same state.
	Apply(command []byte)
}

// Clock abstracts time so election and heartbeat timeouts can be driven
// deterministically in tests instead of with real sleeps.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// After returns a channel that receives the time once d has elapsed,
	// like time.After.
	After(d time.Duration) <-chan time.Time
}

// SystemClock is the Clock backed by the real wall clock, for production
// use.
type SystemClock struct{}

// Now returns time.Now().
func (SystemClock) Now() time.Time { return time.Now() }

// After returns time.After(d).
func (SystemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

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
	// at index i is log[i] and an empty log has lastLogIndex 0. The
	// sentinel lets "the entry before index 1" be checked like any other
	// entry in AppendEntries' consistency check (§5.3). See DECISIONS.md
	// D005.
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
// strings, or duplicates. transport, sm, and clock must be non-nil. NewNode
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
	ID           string
	Role         Role
	Term         int
	VotedFor     string
	CommitIndex  int
	LastApplied  int
	LastLogIndex int
	LastLogTerm  int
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
// log is empty. The caller must hold n.mu.
func (n *Node) lastLogIndex() int {
	return len(n.log) - 1
}

// lastLogTerm returns the term of the last entry in the log, or 0 if the
// log is empty. Used by the election restriction (§5.4.1). The caller must
// hold n.mu.
func (n *Node) lastLogTerm() int {
	return n.log[len(n.log)-1].Term
}
