// Package transport carries Raft RPCs between nodes. It implements
// raft.Transport, which is declared in internal/raft next to the code that
// uses it (see DECISIONS.md D004).
//
// Why an in-memory network first: Raft's hard cases (split votes, a leader
// cut off from the majority, lost replies, a lagging follower catching up)
// all come from the network misbehaving. Network runs every node of a
// cluster inside one process and lets a test partition nodes, cut one
// direction of a link, and drop, delay and duplicate messages. Faults come
// from a seeded generator, so their rates are reproducible and a sequence of
// RPCs sent one at a time replays exactly. That makes the election and
// replication tests in M1 and M2, and the fault-injection harness in M6,
// possible without sockets or sleeps on a real network. A transport for
// multi-process clusters will be added to this package later.
package transport

import (
	"errors"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Handler is the receiving side of the Raft RPCs: the code that runs on a
// node when a RequestVote, PreVote, AppendEntries or InstallSnapshot arrives.
// *raft.Node satisfies it, with every receiver rule of Figures 2 and 13.
//
// Handlers may be called concurrently from many goroutines, may be given a
// request they have handled before, even after newer ones, and should return
// promptly. HandleInstallSnapshot is the exception: it takes time in
// proportion to the snapshot's size and waits for an Apply or a snapshot in
// progress. The in-memory Network runs it, like the others, on the sender's
// goroutine.
type Handler interface {
	// HandleRequestVote runs the RequestVote receiver rules (Figure 2,
	// §5.2, §5.4.1) and returns the reply to send back.
	HandleRequestVote(args raft.RequestVoteArgs) raft.RequestVoteReply
	// HandlePreVote answers a PreVote (§9.6 of the dissertation) and
	// returns the reply to send back. It changes nothing on the node.
	HandlePreVote(args raft.PreVoteArgs) raft.PreVoteReply
	// HandleAppendEntries runs the AppendEntries receiver rules (Figure 2,
	// §5.3) and returns the reply to send back.
	HandleAppendEntries(args raft.AppendEntriesArgs) raft.AppendEntriesReply
	// HandleInstallSnapshot runs the InstallSnapshot receiver rules (Figure
	// 13, §7) and returns the reply to send back.
	HandleInstallSnapshot(args raft.InstallSnapshotArgs) raft.InstallSnapshotReply
}

// Errors returned by Transport implementations in this package. They are
// wrapped with the sender and receiver IDs; test for them with errors.Is.
// Either one means the RPC did not complete, which Raft handles by
// retrying later (§5.1).
var (
	// ErrUnreachable means the peer is unknown to the network, or that the
	// way to it or back from it is cut. If only the way back is cut, including
	// by a cut made while the peer is handling the request, the request's side
	// effects have happened and only the reply is lost.
	ErrUnreachable = errors.New("transport: peer unreachable")
	// ErrDropped means the network lost the request or the reply. When the
	// reply is lost the peer has already handled the request, so its side
	// effects (a granted vote, appended entries) have happened even though
	// the caller sees an error.
	ErrDropped = errors.New("transport: message dropped")
)
