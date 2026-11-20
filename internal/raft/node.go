package raft

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
)

// Node is one member of a Raft cluster. It holds the state listed in
// Figure 2 of the paper. The RequestVote receiver is in requestvote.go; the
// AppendEntries receiver, election timer, and replication logic arrive in
// later milestones.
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
	persister Persister
	// logger already carries the "node" attribute; code that logs adds
	// "term" and "role" (AGENTS.md).
	logger *slog.Logger

	mu sync.Mutex

	// role is not part of Figure 2's state table but is implied by §5.1:
	// every node is a follower, candidate, or leader.
	role Role

	// Persistent state on all servers (Figure 2). The paper requires these
	// to be on stable storage before responding to RPCs. currentTerm and
	// votedFor are saved through persister (see setTermAndVote) and only
	// change here once the save succeeded, so they always equal the last
	// saved PersistentState. The log is kept in memory only until M3.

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

// Config holds everything NewNode needs to build a Node. Required fields
// must be set; optional fields have the zero-value defaults documented on
// each field, applied by Config.withDefaults, which NewNode calls.
//
// Config grows with the milestones that need new dependencies (injectable
// randomness in #4, for example); adding a field does not change NewNode's
// signature or any existing caller. See DECISIONS.md D007.
type Config struct {
	// ID identifies this node. Required: must be non-empty.
	ID string
	// Peers lists the IDs of every other member of the cluster. It may be
	// empty (a single-node cluster) but must not contain ID, empty
	// strings, or duplicates. NewNode copies it, so the caller may reuse
	// the slice.
	Peers []string
	// Transport sends RPCs to peers. Required.
	Transport Transport
	// StateMachine receives committed commands. Required.
	StateMachine StateMachine
	// Persister stores currentTerm and votedFor. Required, with no default:
	// a node that silently fell back to memory could lose its vote in a
	// crash and vote twice in one term (DECISIONS.md D008). Tests and
	// single-process simulations use a *MemoryPersister.
	Persister Persister
	// Clock drives timeouts. Optional: nil means SystemClock{}. Tests
	// inject a fake.
	Clock Clock
	// Logger receives the node's log output. Optional: nil means
	// slog.Default(). NewNode adds a "node" attribute with ID, so callers
	// do not need to.
	Logger *slog.Logger
}

// NewNode returns a node that starts, like every Raft server, as a follower
// with an empty log (§5.2). Its currentTerm and votedFor are the ones
// cfg.Persister last saved: term 0 and no vote for a new Persister, or the
// state of an earlier node that used the same Persister, which is how a
// restarted node keeps the vote it already cast (§5.2).
//
// NewNode validates cfg as documented on each Config field and returns an
// error naming the first invalid field (e.g. "Config.Transport"). A typed
// nil pointer wrapped in a non-nil interface (for example a nil
// *MyTransport) is not detected. It also returns an error if the Persister
// fails to load or holds an impossible state (a negative term, or a vote in
// term 0).
//
// NewNode does not start any goroutines.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ID == "" {
		return nil, errors.New("raft: Config.ID must not be empty")
	}
	seen := make(map[string]bool, len(cfg.Peers))
	for _, p := range cfg.Peers {
		switch {
		case p == "":
			return nil, errors.New("raft: Config.Peers must not contain an empty ID")
		case p == cfg.ID:
			return nil, fmt.Errorf("raft: Config.Peers must not include the node itself (%q)", cfg.ID)
		case seen[p]:
			return nil, fmt.Errorf("raft: Config.Peers contains %q twice", p)
		}
		seen[p] = true
	}
	if cfg.Transport == nil {
		return nil, errors.New("raft: Config.Transport must not be nil")
	}
	if cfg.StateMachine == nil {
		return nil, errors.New("raft: Config.StateMachine must not be nil")
	}
	if cfg.Persister == nil {
		return nil, errors.New("raft: Config.Persister must not be nil")
	}

	cfg = cfg.withDefaults()

	ps, err := cfg.Persister.LoadState()
	if err != nil {
		return nil, fmt.Errorf("raft: loading persistent state: %w", err)
	}
	if ps.CurrentTerm < 0 {
		return nil, fmt.Errorf("raft: loaded persistent state has negative term %d", ps.CurrentTerm)
	}
	if ps.CurrentTerm == 0 && ps.VotedFor != "" {
		// No election happens in term 0 (HandleRequestVote rejects it), so
		// a vote recorded there means the stored state is corrupt.
		return nil, fmt.Errorf("raft: loaded persistent state has a vote for %q in term 0", ps.VotedFor)
	}

	return &Node{
		id:          cfg.ID,
		peers:       append([]string(nil), cfg.Peers...),
		transport:   cfg.Transport,
		sm:          cfg.StateMachine,
		clock:       cfg.Clock,
		persister:   cfg.Persister,
		logger:      cfg.Logger.With("node", cfg.ID),
		role:        Follower,
		currentTerm: ps.CurrentTerm,
		votedFor:    ps.VotedFor,
		log:         []LogEntry{{Term: 0}}, // sentinel at index 0, see Node.log
	}, nil
}

// withDefaults returns a copy of c with every unset optional field replaced
// by its documented default. It is the only place defaults are chosen.
func (c Config) withDefaults() Config {
	if c.Clock == nil {
		c.Clock = SystemClock{}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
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
// log holds only the sentinel. Used by the election restriction (§5.4.1).
// The caller must hold n.mu.
func (n *Node) lastLogTerm() int {
	return n.log[len(n.log)-1].Term
}
