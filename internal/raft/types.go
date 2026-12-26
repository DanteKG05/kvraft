package raft

import "fmt"

// Role is the part a server currently plays in the cluster (§5.1). Every
// server is in exactly one role at a time.
//
// The zero value is Follower, because every server starts as a follower
// (§5.2).
type Role int

const (
	// Follower is passive: it only responds to RPCs from leaders and
	// candidates (§5.1).
	Follower Role = iota
	// Candidate is a server trying to become leader by collecting votes
	// (§5.2).
	Candidate
	// Leader handles all client requests and replicates its log to the
	// followers (§5.1, §5.3).
	Leader
)

// String returns the lower-case role name, e.g. "follower". It is used in
// logs and in the HTTP status API.
func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

// MarshalText encodes r as its name, so that JSON (for example the HTTP
// status API) shows "leader" rather than 2. It returns an error for a
// value that is not one of the three roles.
func (r Role) MarshalText() ([]byte, error) {
	switch r {
	case Follower, Candidate, Leader:
		return []byte(r.String()), nil
	default:
		return nil, fmt.Errorf("raft: cannot encode unknown %v", r)
	}
}

// UnmarshalText decodes a role name written by MarshalText, so a client
// of the status API can decode a Status back.
func (r *Role) UnmarshalText(text []byte) error {
	for _, role := range []Role{Follower, Candidate, Leader} {
		if string(text) == role.String() {
			*r = role
			return nil
		}
	}
	return fmt.Errorf("raft: unknown role %q", text)
}

// LogEntry is one slot of the replicated log (Figure 2, "log[]"): a command
// for the state machine plus the term in which the leader received it.
//
// An entry's index is its position in the log rather than a stored field;
// see Node.log for how positions map to indices.
type LogEntry struct {
	// Term is the leader's term when the entry was created (§5.3). Terms
	// are what the consistency check in AppendEntries compares.
	Term int
	// Command is an opaque, already-encoded state machine command. Raft
	// never interprets it; it only replicates it and hands it to the
	// StateMachine once committed. It is nil for the sentinel entry at
	// index 0. An empty Command is a no-op: the entry a leader appends
	// when it wins an election (§8, DECISIONS.md D018) and for each read
	// barrier (D021), which the StateMachine is still given so that it sees
	// every index.
	Command []byte
}

// RequestVoteArgs are the arguments of the RequestVote RPC, sent by
// candidates to gather votes (Figure 2, §5.2).
type RequestVoteArgs struct {
	// Term is the candidate's term.
	Term int
	// CandidateID is the candidate requesting the vote.
	CandidateID string
	// LastLogIndex is the index of the candidate's last log entry (§5.4.1).
	LastLogIndex int
	// LastLogTerm is the term of the candidate's last log entry (§5.4.1).
	LastLogTerm int
}

// RequestVoteReply is the result of the RequestVote RPC (Figure 2).
type RequestVoteReply struct {
	// Term is the receiver's currentTerm, for the candidate to update
	// itself if it is behind.
	Term int
	// VoteGranted is true if the receiver voted for the candidate.
	VoteGranted bool
}

// PreVoteArgs are the arguments of the PreVote RPC, with which a node that
// timed out asks its peers whether they would vote for it before it raises
// its term (Pre-Vote, §9.6 of Ongaro's dissertation, DECISIONS.md D040). They
// have the shape of RequestVoteArgs, but a receiver that answers one changes
// nothing.
type PreVoteArgs struct {
	// Term is the term the candidate would run in: its currentTerm plus
	// one. The candidate has not adopted it.
	Term int
	// CandidateID is the node that would stand for election.
	CandidateID string
	// LastLogIndex is the index of the candidate's last log entry (§5.4.1).
	LastLogIndex int
	// LastLogTerm is the term of the candidate's last log entry (§5.4.1).
	LastLogTerm int
}

// PreVoteReply is the result of the PreVote RPC.
type PreVoteReply struct {
	// Term is the receiver's currentTerm, for the candidate to update
	// itself if it is behind.
	Term int
	// VoteGranted is true if the receiver would grant a vote in
	// PreVoteArgs.Term: it has not heard from a leader lately, and the
	// candidate's log is at least as up-to-date as its own. Nothing is
	// reserved: the receiver may vote for another candidate afterwards.
	VoteGranted bool
}

// AppendEntriesArgs are the arguments of the AppendEntries RPC, sent by the
// leader to replicate log entries (§5.3) and, with no entries, as a
// heartbeat (§5.2).
type AppendEntriesArgs struct {
	// Term is the leader's term.
	Term int
	// LeaderID lets followers redirect clients to the leader.
	LeaderID string
	// PrevLogIndex is the index of the log entry immediately preceding the
	// new ones.
	PrevLogIndex int
	// PrevLogTerm is the term of the entry at PrevLogIndex.
	PrevLogTerm int
	// Entries are the log entries to store; empty for a heartbeat.
	Entries []LogEntry
	// LeaderCommit is the leader's commitIndex.
	LeaderCommit int
}

// AppendEntriesReply is the result of the AppendEntries RPC (Figure 2).
type AppendEntriesReply struct {
	// Term is the receiver's currentTerm, for the leader to update itself
	// if it is behind.
	Term int
	// Success is true if the follower contained an entry matching
	// PrevLogIndex and PrevLogTerm, and so now holds Entries after it.
	Success bool
}

// InstallSnapshotArgs are the arguments of the InstallSnapshot RPC, by which
// a leader hands a follower the state in place of log entries it has
// discarded (Figure 13, §7). The snapshot travels whole, so the paper's
// offset and done fields are not here (DECISIONS.md D029).
type InstallSnapshotArgs struct {
	// Term is the leader's term.
	Term int
	// LeaderID lets followers redirect clients to the leader.
	LeaderID string
	// Snapshot is the state and the index and term of the last entry it
	// includes (lastIncludedIndex, lastIncludedTerm and data in Figure 13).
	Snapshot Snapshot
}

// InstallSnapshotReply is the result of the InstallSnapshot RPC.
type InstallSnapshotReply struct {
	// Term is the receiver's currentTerm, for the leader to update itself
	// if it is behind.
	Term int
	// Success is true if the receiver now agrees with the leader's log
	// through the snapshot's last included index, whether it installed the
	// snapshot or already had those entries. It is not in Figure 13: a
	// receiver that could not save the snapshot has to be told apart from
	// one that did, or the leader would count entries it does not hold.
	Success bool
}
