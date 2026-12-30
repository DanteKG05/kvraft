package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// Node is one member of a Raft cluster. It holds the state listed in
// Figure 2 of the paper. The RequestVote receiver is in requestvote.go,
// the election timer and candidate side in election.go, the PreVote round
// that precedes an election and its receiver in prevote.go, the
// AppendEntries receiver (including its log rules) in appendentries.go, the
// InstallSnapshot receiver in installsnapshot.go and its sender in
// sendsnapshot.go, the leader's heartbeat timer in heartbeat.go, and the leader side of log replication
// (Propose, nextIndex, matchIndex, advancing commitIndex) in
// replication.go. The apply loop, which feeds committed entries to the
// state machine, and WaitApplied are in apply.go; ReadBarrier, which makes
// reads linearizable, is in read.go. The helpers that change
// term and vote, and the rules the leader's two RPCs share (acceptLeader),
// are at the end of this file.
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
	// electionTimeout is the shortest election timeout; each timeout is
	// drawn from [electionTimeout, 2*electionTimeout) (§5.2).
	electionTimeout time.Duration
	// heartbeatInterval is how often a leader sends heartbeats. It is
	// below electionTimeout, so followers hear from a live leader before
	// they time out (§5.2, §5.6).
	heartbeatInterval time.Duration

	// wg counts the goroutines the node has started (one per outstanding
	// RPC), so Stop can wait for them.
	wg sync.WaitGroup
	// applyWG counts the apply loop (apply.go), which runs from Start to
	// Stop. It is separate from wg because WaitForRPCs waits for wg, and
	// the apply loop only ends when the node is stopped.
	applyWG sync.WaitGroup

	// smMu is held by whoever is using the state machine or saving a
	// snapshot: the apply loop, over one entry's Apply and the snapshot that
	// may follow it, and the InstallSnapshot receiver, over an
	// installation. That keeps Apply, Snapshot and Restore from running at
	// once, and saves of the snapshot in order. It is locked before mu,
	// never while holding it.
	smMu sync.Mutex

	mu sync.Mutex

	// rand draws election timeouts. *rand.Rand is not safe for concurrent
	// use, which is why it is guarded by mu.
	rand *rand.Rand

	// Lifecycle (see Start and Stop). ctx is the parent of every RPC the
	// node sends and is cancelled by Stop; it is nil before Start.
	started, stopped bool
	ctx              context.Context
	cancel           context.CancelFunc

	// Election timer (§5.2). stopElectionTimer cancels the pending timer;
	// it is nil unless the node is running. electionTimerGen is bumped
	// every time the timer is re-armed, so a callback from a timer that
	// was replaced after it fired can tell it is stale.
	stopElectionTimer func() bool
	electionTimerGen  uint64

	// election is the most recent election this node started, or nil if
	// it never started one. It is running only while role is Candidate.
	election *election

	// preElection is the latest round of PreVote questions this node asked,
	// or nil (prevote.go). Its replies count only while it is still this
	// field, and it is dropped when a won round starts the election, when the
	// node hears from a leader (acceptLeader) or becomes leader, and when
	// the next round replaces it; a round that merely falls short stays
	// until then, its replies already counted.
	// lastLeaderContact is when a valid AppendEntries or InstallSnapshot of
	// the current leader last arrived; the zero time means none since the
	// node was built. HandlePreVote refuses while it is recent.
	preElection       *preElection
	lastLeaderContact time.Time

	// Heartbeats (§5.2), running only while role is Leader; see
	// heartbeat.go. stopHeartbeatTimer and heartbeatTimerGen work like
	// their election timer counterparts. leaderCtx is the parent context
	// of every AppendEntries sent in the current leadership (heartbeats
	// and replication alike) and leaderCancel cancels them when the node
	// steps down. stopHeartbeatTimer, leaderCtx
	// and leaderCancel are non-nil exactly while the node is a running
	// leader: becomeLeader sets them, and becomeFollower and Stop clear
	// them (a stopped leader keeps its role but not these, and a leader
	// set up directly by a test has none).
	stopHeartbeatTimer func() bool
	heartbeatTimerGen  uint64
	leaderCtx          context.Context
	leaderCancel       context.CancelFunc

	// role is not part of Figure 2's state table but is implied by §5.1:
	// every node is a follower, candidate, or leader.
	role Role

	// leaderID is the node this node believes leads currentTerm, or "" if
	// it has not heard from one in this term: its own ID once it wins an
	// election, the sender of a valid AppendEntries of the term otherwise. Raising the term clears it (setTermAndVote). It is how a
	// follower tells a client where to send its writes (Status.LeaderID).
	leaderID string

	// progress is closed, and replaced by a new channel, whenever
	// commitIndex or lastApplied rises and when the node is stopped
	// (notifyProgress). The apply loop
	// and WaitApplied wait on it, which lets them also wait on a context
	// or on Stop, as a sync.Cond could not.
	progress chan struct{}

	// Persistent state on all servers (Figure 2). The paper requires these
	// to be on stable storage before responding to RPCs. currentTerm and
	// votedFor are saved through persister (see setTermAndVote) and only
	// change here once the save succeeded, so they always equal the last
	// saved PersistentState. The log is changed in the persister before
	// n.log changes (Propose, mergeEntries, compactLog, installSnapshot), so
	// n.log[1:] always equals the stored log after its base (D016, D027,
	// D029).

	// currentTerm is the latest term this node has seen, starting at 0 and
	// increasing monotonically.
	currentTerm int
	// votedFor is the candidate that received this node's vote in
	// currentTerm, or "" if it has not voted.
	votedFor string
	// log holds the log entries. It is 1-indexed like the paper: log[0]
	// is a sentinel that is never applied, and the entry at index
	// baseIndex+i is log[i]. While baseIndex is 0 the sentinel has Term 0,
	// the entry at index i is log[i], and a log with no real entries has
	// lastLogIndex 0. The sentinel lets "the entry before index 1" be
	// checked like any other entry in AppendEntries' consistency check
	// (§5.3). See DECISIONS.md D005.
	//
	// Nothing outside logindex.go may use a log index as a position in
	// log: that file's helpers (lastLogIndex, termAt, commandAt,
	// entriesFrom, appendToLog, truncateLog, discardLogPrefix) do the
	// translation, so that compaction can discard a prefix by raising
	// baseIndex (D024).
	//
	// Invariant: len(log) >= 1. Code that trims the log must keep a sentinel
	// in place.
	log []LogEntry
	// baseIndex is the log index of the sentinel, log[0]: 0 until
	// compaction discards a prefix of the log or a snapshot replaces the log,
	// then the last index the log no longer covers, whose term the sentinel
	// keeps. It equals the Persister's log base (D026, D028), and a snapshot
	// covers it.
	// Invariant: baseIndex <= lastApplied <= commitIndex.
	baseIndex int
	// discarded keeps the terms of the entries removed from log since the
	// node was built, so that WaitApplied can still say whether an entry it
	// waited for is the proposed one, and marks the indices a received
	// snapshot covered without the node knowing their terms (logindex.go).
	discarded []termRun

	// Snapshots (§7, snapshot.go). snapshotThreshold is
	// Config.SnapshotThreshold. lastSnapshot is the index at which the node
	// last tried to save a snapshot of its own, or that of the last one it
	// started from or saved for the leader.
	snapshotThreshold int
	lastSnapshot      int

	// Volatile state on all servers (Figure 2).

	// commitIndex is the index of the highest log entry known to be
	// committed, starting at 0 and increasing monotonically.
	commitIndex int
	// lastApplied is the index of the highest log entry applied to the
	// state machine, starting at 0 and increasing monotonically.
	// Invariant: lastApplied <= commitIndex.
	lastApplied int

	// Volatile state on leaders (Figure 2). The maps below are nil unless role
	// is Leader and are reinitialized after every election.

	// nextIndex is, for each peer, the index of the next log entry to send
	// to that peer (initialized to the leader's last log index + 1).
	nextIndex map[string]int
	// matchIndex is, for each peer, the index of the highest log entry
	// known to be replicated on that peer (initialized to 0).
	matchIndex map[string]int
	// snapshotSends is what the leader remembers of the snapshots it sends,
	// by peer: whether one is outstanding, and when the next may start
	// (sendsnapshot.go).
	snapshotSends map[string]snapshotSend
	// appendInFlight holds the peers with an AppendEntries outstanding: sent,
	// and neither answered nor failed yet. The leader keeps at most one per
	// peer (replication.go, D043).
	appendInFlight map[string]bool
	// lastReply is, for each peer, when the leader last got a reply from it
	// in its own term, to either AppendEntries or InstallSnapshot, whether
	// the peer accepted the request or not. The heartbeat timer steps the
	// leader down when a majority has not replied for an election timeout
	// (checkquorum.go). It is nil unless role is Leader; a peer missing from
	// it has never replied.
	lastReply map[string]time.Time
}

// Config holds everything NewNode needs to build a Node. Required fields
// must be set; optional fields have the zero-value defaults documented on
// each field, applied by Config.withDefaults, which NewNode calls.
//
// Config grows with the milestones that need new dependencies; adding a
// field does not change NewNode's signature or any existing caller. See
// DECISIONS.md D007.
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
	// Persister stores currentTerm, votedFor, the log and the snapshot.
	// Required, with no default:
	// a node that silently fell back to memory could lose its vote in a
	// crash and vote twice in one term (DECISIONS.md D008). Tests and
	// single-process simulations use a *MemoryPersister, and a node that must
	// survive a crash uses a *FilePersister (D015).
	Persister Persister
	// Clock drives timeouts. Optional: nil means SystemClock{}. Tests
	// inject a fake.
	Clock Clock
	// Logger receives the node's log output. Optional: nil means
	// slog.Default(). NewNode adds a "node" attribute with ID, so callers
	// do not need to.
	Logger *slog.Logger
	// ElectionTimeout is the shortest election timeout. Every time the
	// node arms its election timer it draws a fresh timeout uniformly from
	// [ElectionTimeout, 2*ElectionTimeout), so that nodes rarely time out
	// together and split votes resolve quickly (§5.2). Optional: zero
	// means DefaultElectionTimeout. Must not be negative.
	ElectionTimeout time.Duration
	// HeartbeatInterval is how often a leader sends heartbeats to its
	// followers (§5.2). It must be less than ElectionTimeout, otherwise
	// followers would time out between two heartbeats of a live leader;
	// the paper asks for the time to reach every peer to be an order of
	// magnitude below the election timeout (§5.6). Optional: zero means
	// ElectionTimeout / 3 (50ms with the default ElectionTimeout), so
	// changing ElectionTimeout alone keeps the two consistent. Must not be
	// negative.
	HeartbeatInterval time.Duration
	// Rand is the source of the randomized election timeouts. Optional:
	// nil means a generator seeded randomly. Tests set a seeded generator
	// so that every run picks the same timeouts. The node uses it only
	// with its mutex held, so it must not be shared with another node or
	// used by the caller after NewNode.
	Rand *rand.Rand
	// SnapshotThreshold is how many entries the node applies between two
	// snapshots of the state machine. After saving one, it discards from its
	// log the entries the snapshot covers, except the last SnapshotThreshold of
	// them, which a peer that is only a little behind can still be sent
	// (§7, DECISIONS.md D030). Optional: zero means no snapshots, so the log
	// only grows. Must not be negative.
	SnapshotThreshold int
}

// DefaultElectionTimeout is the ElectionTimeout used when Config leaves it
// zero. With it, timeouts fall in 150–300ms, the range the paper's
// experiments recommend (§9.3).
const DefaultElectionTimeout = 150 * time.Millisecond

// NewNode returns a node that starts, like every Raft server, as a follower
// (§5.2). Its currentTerm, votedFor and log are the ones cfg.Persister last
// saved: term 0, no vote and an empty log for a new Persister, or the state
// of an earlier node that used the same Persister, which is how a restarted
// node keeps the vote it already cast (§5.2) and the entries it
// acknowledged (§5.3, §5.4.1). commitIndex and lastApplied are volatile and
// start at 0 (Figure 2), unless the Persister holds a snapshot: then NewNode
// restores cfg.StateMachine from it and both start at its last included
// index, so only later entries are applied (§7). If that snapshot reaches
// past the stored log, or the log disagrees with it, NewNode first saves it
// again and then replaces the log, which finishes an installation that a
// crash interrupted (InstallLogBase, D028).
//
// NewNode validates cfg as documented on each Config field and returns an
// error naming the first invalid field (e.g. "Config.Transport"). A typed
// nil pointer wrapped in a non-nil interface (for example a nil
// *MyTransport) is not detected. It also returns an error if the Persister
// fails to load or holds an impossible state (a negative term, a vote in
// term 0, a log whose terms are below 1, decrease, or exceed the term, or a
// snapshot that cannot belong to that term and log: see checkStoredSnapshot),
// if the state machine refuses the snapshot, or if the log has to be replaced
// and the Persister fails to.
//
// NewNode does not start any goroutines or timers; call Start for that.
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
	if cfg.ElectionTimeout < 0 {
		return nil, fmt.Errorf("raft: Config.ElectionTimeout must not be negative, got %v", cfg.ElectionTimeout)
	}
	if cfg.HeartbeatInterval < 0 {
		return nil, fmt.Errorf("raft: Config.HeartbeatInterval must not be negative, got %v", cfg.HeartbeatInterval)
	}
	if cfg.SnapshotThreshold < 0 {
		return nil, fmt.Errorf("raft: Config.SnapshotThreshold must not be negative, got %d", cfg.SnapshotThreshold)
	}

	cfg = cfg.withDefaults()
	// Checked after the defaults, since either side may be a default. A
	// zero interval can only come from an ElectionTimeout under 3ns.
	if cfg.HeartbeatInterval <= 0 || cfg.HeartbeatInterval >= cfg.ElectionTimeout {
		return nil, fmt.Errorf("raft: Config.HeartbeatInterval (%v) must be positive and less than ElectionTimeout (%v)",
			cfg.HeartbeatInterval, cfg.ElectionTimeout)
	}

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

	entries, err := cfg.Persister.LoadLog()
	if err != nil {
		return nil, fmt.Errorf("raft: loading log: %w", err)
	}
	base, baseTerm, err := cfg.Persister.LoadLogBase()
	if err != nil {
		return nil, fmt.Errorf("raft: loading log base: %w", err)
	}
	if err := checkStoredLog(base, baseTerm, entries, ps.CurrentTerm); err != nil {
		return nil, fmt.Errorf("raft: loaded log is corrupt: %w", err)
	}
	snap, err := cfg.Persister.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("raft: loading snapshot: %w", err)
	}
	replaceLog, err := checkStoredSnapshot(snap, ps.CurrentTerm, base, baseTerm, entries)
	if err != nil {
		return nil, fmt.Errorf("raft: stored snapshot and log do not fit: %w", err)
	}
	// Restore after the checks, so that a NewNode that fails them has not
	// touched the state machine, and before the log is replaced, so that a
	// snapshot the state machine refuses costs no entry.
	if snap.LastIncludedIndex > 0 {
		if err := cfg.StateMachine.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("raft: restoring the snapshot at index %d: %w", snap.LastIncludedIndex, err)
		}
	}
	logger := cfg.Logger.With("node", cfg.ID)
	if replaceLog {
		logger.Warn("the snapshot supersedes the stored log, discarding the log",
			"term", ps.CurrentTerm, "role", Follower.String(), "snapshot_index", snap.LastIncludedIndex,
			"snapshot_term", snap.LastIncludedTerm, "base_index", base, "last_log_index", base+len(entries))
		// The loaded snapshot's rename may not be durable yet, so save it
		// again before discarding entries on the strength of it (D025).
		if err := cfg.Persister.SaveSnapshot(snap); err != nil {
			return nil, fmt.Errorf("raft: saving the loaded snapshot again: %w", err)
		}
		if err := cfg.Persister.InstallLogBase(snap.LastIncludedIndex, snap.LastIncludedTerm); err != nil {
			return nil, fmt.Errorf("raft: replacing the log with the snapshot's base: %w", err)
		}
		// Nothing follows the snapshot: a log that had its last entry would
		// not have needed replacing.
		base, baseTerm, entries = snap.LastIncludedIndex, snap.LastIncludedTerm, nil
	}

	return &Node{
		id:                cfg.ID,
		peers:             append([]string(nil), cfg.Peers...),
		transport:         cfg.Transport,
		sm:                cfg.StateMachine,
		clock:             cfg.Clock,
		persister:         cfg.Persister,
		logger:            logger,
		electionTimeout:   cfg.ElectionTimeout,
		heartbeatInterval: cfg.HeartbeatInterval,
		rand:              cfg.Rand,
		role:              Follower,
		progress:          make(chan struct{}),
		currentTerm:       ps.CurrentTerm,
		votedFor:          ps.VotedFor,
		// The sentinel, which stands for the log's base (index 0, term 0, if
		// none), then the stored entries.
		log:       append([]LogEntry{{Term: baseTerm}}, entries...),
		baseIndex: base,
		// A snapshot holds only applied, and so committed, entries.
		commitIndex:       snap.LastIncludedIndex,
		lastApplied:       snap.LastIncludedIndex,
		snapshotThreshold: cfg.SnapshotThreshold,
		lastSnapshot:      snap.LastIncludedIndex,
	}, nil
}

// checkStoredLog returns an error if base, baseTerm and entries, read from a
// Persister, could not have been written by a node whose stored term is
// currentTerm. A node only stores entries from a leader's log, whose terms
// start at 1 and never decrease (§5.3), and only after it has saved the
// entry's term as its own or a lower one, so a log that breaks either rule is
// corrupt. Starting from one would break the election restriction (§5.4.1),
// which relies on a log ending in its highest term. base and baseTerm stand
// for the log's base and are both 0 if there is none.
func checkStoredLog(base, baseTerm int, entries []LogEntry, currentTerm int) error {
	if base < 0 || (base == 0) != (baseTerm == 0) || baseTerm < 0 || baseTerm > currentTerm {
		return fmt.Errorf("base index %d has term %d, with stored term %d", base, baseTerm, currentTerm)
	}
	prev := max(baseTerm, 1)
	for i, e := range entries {
		index := base + 1 + i
		switch {
		case e.Term < 1:
			return fmt.Errorf("entry %d has term %d", index, e.Term)
		case e.Term < prev:
			return fmt.Errorf("entry %d has term %d after an entry of term %d", index, e.Term, prev)
		case e.Term > currentTerm:
			return fmt.Errorf("entry %d has term %d, above the stored term %d", index, e.Term, currentTerm)
		}
		prev = e.Term
	}
	return nil
}

// checkStoredSnapshot returns an error if snap cannot go with the stored term
// and the log that starts after base. replaceLog is true if the log does not
// have the snapshot's last entry: it ends before it, or has another term at
// its index. A node's own snapshot never does that, since it covers only
// applied entries, which the log holds until they are compacted. A snapshot
// received from a leader can, if the node stopped between saving it and
// replacing the log (§7, D028).
//
// It is an error for the snapshot to
//
//   - end before the base;
//   - end at the base with another term than the base's;
//   - end after the base with a term below the base's (the entry at the base
//     was committed, and terms never decrease along a log);
//   - have a term above the stored one, which a node saves before anything
//     from that term.
func checkStoredSnapshot(snap Snapshot, currentTerm, base, baseTerm int, entries []LogEntry) (replaceLog bool, err error) {
	index, term := snap.LastIncludedIndex, snap.LastIncludedTerm
	switch {
	case index == 0:
		if base != 0 {
			return false, fmt.Errorf("the log starts after index %d and there is no snapshot", base)
		}
		return false, nil
	case index < base:
		return false, fmt.Errorf("the snapshot ends at index %d, before the log's base %d", index, base)
	case term < 1 || term > currentTerm:
		return false, fmt.Errorf("the snapshot has term %d, with stored term %d", term, currentTerm)
	case index == base && term != baseTerm:
		return false, fmt.Errorf("the snapshot has term %d at index %d, where the log has term %d", term, index, baseTerm)
	case term < baseTerm:
		return false, fmt.Errorf("the snapshot has term %d at index %d, below the term %d of the log's base %d", term, index, baseTerm, base)
	case index == base:
		return false, nil
	}
	return !holdsEntry(entries, base, index, term), nil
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
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = DefaultElectionTimeout
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = c.ElectionTimeout / 3
	}
	if c.Rand == nil {
		c.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	return c
}

// Status is a point-in-time snapshot of a node's state, for tests,
// logging, and the HTTP status API (GET /status). Its JSON form uses
// snake_case field names and encodes Role as its name, for example
// {"id":"n1","role":"leader","term":3,...}.
type Status struct {
	// ID is the node's ID.
	ID string `json:"id"`
	// Role is the node's current role, as the node itself sees it. A
	// leader cut off from the majority keeps reporting Leader for up to an
	// election timeout, after which it steps down (DECISIONS.md D041); a
	// leader that is paused, or that holds its mutex for that long, can
	// report it for longer, so Leader is not proof that the node currently
	// leads the cluster.
	Role Role `json:"role"`
	// Term is the node's currentTerm.
	Term int `json:"term"`
	// VotedFor is the candidate this node voted for in Term, or "" if it
	// has not voted in Term.
	VotedFor string `json:"voted_for"`
	// LeaderID is the node this node believes leads Term: itself for a
	// leader, the sender of the Term's AppendEntries for a follower that
	// has heard from one, and "" if it has not heard from a leader in
	// Term. A client uses it to find the leader to write to. Like Role, it
	// is only what this node knows: a node cut off from the cluster keeps
	// naming an old leader until it hears a higher term.
	LeaderID string `json:"leader_id"`
	// CommitIndex is the highest log index known to be committed.
	CommitIndex int `json:"commit_index"`
	// LastApplied is the highest log index applied to the state machine.
	LastApplied int `json:"last_applied"`
	// LastLogIndex is the index of the last log entry; 0 if the log holds
	// only the sentinel.
	LastLogIndex int `json:"last_log_index"`
	// LastLogTerm is the term of the last log entry; 0 if the log holds
	// only the sentinel.
	LastLogTerm int `json:"last_log_term"`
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
		LeaderID:     n.leaderID,
		CommitIndex:  n.commitIndex,
		LastApplied:  n.lastApplied,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
}

// setTermAndVote makes term and votedFor the node's currentTerm and
// votedFor, saving them through the Persister first (Figure 2: persistent
// state is updated on stable storage before responding to RPCs). If the
// save fails, the node's state is left unchanged and the error is returned.
// If neither value changes, nothing is saved.
//
// It changes only persistent state. A caller that raises the term must
// call becomeFollower afterwards, and only if setTermAndVote succeeded, so
// that a failed save leaves the role unchanged too (DECISIONS.md D008);
// updateTermAndVote does both.
//
// term must not be lower than n.currentTerm (§5.1: terms only increase);
// setTermAndVote panics if it is, since that is a bug in the caller. The
// caller must hold n.mu.
func (n *Node) setTermAndVote(term int, votedFor string) error {
	if term < n.currentTerm {
		panic(fmt.Sprintf("raft: setTermAndVote(%d) would lower currentTerm %d", term, n.currentTerm))
	}
	if term == n.currentTerm && votedFor == n.votedFor {
		return nil
	}
	if err := n.persister.SaveState(PersistentState{CurrentTerm: term, VotedFor: votedFor}); err != nil {
		return err
	}
	if term > n.currentTerm {
		// Nobody is known to lead the new term yet.
		n.leaderID = ""
	}
	n.currentTerm, n.votedFor = term, votedFor
	return nil
}

// updateTermAndVote saves term and votedFor through setTermAndVote and,
// if that raised currentTerm, makes the node a follower (Figure 2, All
// Servers: "If RPC request or response contains term T > currentTerm: set
// currentTerm = T, convert to follower", §5.1) and logs the change. attrs
// are extra log attributes naming who reported the term, e.g. "candidate"
// or "peer". If the save fails, nothing changes, not even the role, and
// the error is returned (DECISIONS.md D008). The caller must hold n.mu.
func (n *Node) updateTermAndVote(term int, votedFor string, attrs ...any) error {
	oldTerm, oldRole := n.currentTerm, n.role
	if err := n.setTermAndVote(term, votedFor); err != nil {
		return err
	}
	if term > oldTerm {
		n.becomeFollower()
		n.logger.Info("adopted higher term", append([]any{
			"term", n.currentTerm, "role", n.role.String(),
			"old_term", oldTerm, "old_role", oldRole.String(),
		}, attrs...)...)
	}
	return nil
}

// malformedLeader returns why an RPC naming leaderID as the leader of term
// cannot come from a real leader in this cluster, or "" if it can. The
// caller must hold n.mu.
func (n *Node) malformedLeader(leaderID string, term int) string {
	switch {
	case leaderID == "":
		// Also caught by the next case, since NewNode rejects an empty
		// peer ID; kept for the clearer log reason.
		return "empty leader ID"
	case !slices.Contains(n.peers, leaderID):
		return "leader is not a peer"
	case term < 1:
		return "term below 1"
	}
	return ""
}

// acceptLeader runs what AppendEntries and InstallSnapshot share: the rules
// for an RPC from leaderID as the leader of term. It reports whether the
// sender is the leader of the node's current term; if not, the caller rejects
// the request. rpc names the request in log lines. The request must have
// passed malformedLeader, and the caller must hold n.mu.
//
//   - Receiver rule 1: reject if term < currentTerm (§5.1).
//   - All Servers: if term > currentTerm, adopt it, saving it first, forget
//     the vote cast in the old term, and become a follower (§5.1). If the
//     save fails, reject.
//   - Candidates: an RPC from a leader of the candidate's own term means
//     that leader won; the candidate becomes a follower (§5.2).
//   - Followers: an RPC from the current leader resets the election timer
//     (§5.2).
func (n *Node) acceptLeader(rpc, leaderID string, term int) bool {
	// Receiver rule 1 (§5.1): the sender is a deposed leader. Telling it
	// our term makes it step down.
	if term < n.currentTerm {
		n.logger.Debug("rejecting leader RPC: stale term",
			"rpc", rpc, "term", n.currentTerm, "role", n.role.String(),
			"leader", leaderID, "args_term", term)
		return false
	}

	// All Servers (§5.1): adopt a newer term, with no vote cast in it yet.
	// In the same term the vote stays as it is.
	votedFor := n.votedFor
	if term > n.currentTerm {
		votedFor = ""
	}
	if err := n.updateTermAndVote(term, votedFor, "leader", leaderID); err != nil {
		n.logger.Error("rejecting leader RPC: could not persist term",
			"rpc", rpc, "term", n.currentTerm, "role", n.role.String(),
			"leader", leaderID, "args_term", term, "err", err)
		return false
	}

	// From here on term == n.currentTerm, so the sender is the leader of
	// this node's current term.
	switch n.role {
	case Leader:
		// Election Safety (§5.2) allows one leader per term, and this node
		// is it. Another leader of the same term means a bug elsewhere;
		// refuse rather than follow it.
		n.logger.Error("rejecting leader RPC from a second leader of this term",
			"rpc", rpc, "term", n.currentTerm, "role", n.role.String(), "leader", leaderID)
		return false
	case Candidate:
		// Candidates (§5.2): "If AppendEntries RPC received from new
		// leader: convert to follower."
		n.becomeFollower()
		n.logger.Info("following the leader of this term",
			"term", n.currentTerm, "role", n.role.String(), "leader", leaderID)
	}

	n.leaderID = leaderID
	n.lastLeaderContact = n.clock.Now()
	if n.preElection != nil {
		// A live leader answers the question the round asked.
		n.preElection.cancel()
		n.preElection = nil
	}

	// Followers (Figure 2): the leader of the current term is alive, so do
	// not start an election. This happens before the caller looks at its
	// log: a follower whose log does not match is still hearing from a live
	// leader, which will repair the log by stepping nextIndex back
	// (replication.go).
	n.resetElectionTimer()
	return true
}
