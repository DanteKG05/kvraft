package raft

import (
	"errors"
	"fmt"
	"time"
)

// This file holds the leader side of InstallSnapshot (§7, Figure 13): how a
// leader brings a peer up to date when the entries the peer lacks are no longer
// in its log. The receiver is in installsnapshot.go. See DECISIONS.md D030.
//
// A peer needs a snapshot when its nextIndex is at or below baseIndex: the
// request would have to name the entry before nextIndex, and the log has
// discarded it. sendAppendEntriesTo notices and calls sendSnapshotTo. The
// snapshot is the one the node last saved, which covers at least the log's
// base, since a node discards entries only behind a snapshot it has saved
// (compactLog) or installed (D029). It is read from the Persister on the RPC's
// goroutine, so the leader's mutex is not held while a large snapshot is read.

// errLocalSnapshot marks a failure of the leader's own snapshot, as opposed to
// a failed RPC: the Persister holds none that covers the log's base, or cannot
// be read. It is a fault in this node's storage, so it is logged louder than
// a peer that cannot be reached.
var errLocalSnapshot = errors.New("raft: no usable snapshot to send")

// snapshotSend is the leader's record of the snapshots it sends to one peer.
type snapshotSend struct {
	// outstanding is true from the start of an InstallSnapshot until its
	// reply, or failure, has been processed.
	outstanding bool
	// notBefore is the earliest time the next one may start.
	notBefore time.Time
}

// sendSnapshotTo starts sending the saved snapshot to peer, unless one is
// outstanding already or one was started less than a heartbeat interval ago.
// Every request to a peer that is behind the base comes here, from the
// heartbeat and from every Propose, and a snapshot can take longer than a
// heartbeat to transfer and install (D029), so a second one would only pile up
// behind the first on the follower. A peer that is down would otherwise cost
// the leader a read of the whole snapshot for every write. A failed or refused
// snapshot is sent again by a later request. The RPC runs on its own goroutine,
// counted in n.wg, under leaderCtx, and handleInstallSnapshotReply processes
// the reply. The caller must hold n.mu and the node must be the running
// leader.
func (n *Node) sendSnapshotTo(peer string) {
	now := n.clock.Now()
	if s := n.snapshotSends[peer]; s.outstanding || now.Before(s.notBefore) {
		return
	}
	n.snapshotSends[peer] = snapshotSend{outstanding: true, notBefore: now.Add(n.heartbeatInterval)}
	term, ctx, base := n.currentTerm, n.leaderCtx, n.baseIndex
	// Debug, not Info: this repeats every heartbeat interval for a peer that
	// is down or refuses. The success is logged when the reply comes.
	n.logger.Debug("sending a snapshot: the peer needs entries this log no longer holds",
		"term", term, "role", n.role.String(), "peer", peer,
		"next_index", n.nextIndex[peer], "base_index", base)
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		args := InstallSnapshotArgs{Term: term, LeaderID: n.id}
		snap, err := n.persister.LoadSnapshot()
		switch {
		case err != nil:
			err = fmt.Errorf("%w: reading it: %w", errLocalSnapshot, err)
		case snap.LastIncludedIndex < 1:
			err = fmt.Errorf("%w: none is saved", errLocalSnapshot)
		case snap.LastIncludedIndex < base:
			// A node discards entries only behind a snapshot it has saved or
			// installed, so this means the storage lost one. Sending it would
			// leave the peer's nextIndex at or below the base, and the same
			// snapshot would be sent again every interval.
			err = fmt.Errorf("%w: it ends at %d, before the log's base %d", errLocalSnapshot, snap.LastIncludedIndex, base)
		}
		var reply InstallSnapshotReply
		if err == nil {
			args.Snapshot = snap
			// As for AppendEntries, the RPC runs without n.mu.
			reply, err = n.transport.InstallSnapshot(ctx, peer, args)
		}
		n.handleInstallSnapshotReply(peer, args, reply, err)
	}()
}

// handleInstallSnapshotReply processes the result of an InstallSnapshot sent
// with args, with the same rules as handleAppendEntriesReply for a reply from
// an earlier leadership, from a node that could not adopt the term, or from a
// peer that is further ahead. It acquires n.mu itself.
//
// A success means the peer now agrees with this leader's log through the
// snapshot's last entry (D029), so matchIndex and nextIndex rise to it, if
// they are not already higher: a reply that arrives late, or twice, or after
// the peer caught up some other way, changes nothing. AppendEntries then
// carries on from there. A refusal and a failed RPC leave nextIndex where it
// is, and the next request to the peer sends the snapshot again.
func (n *Node) handleInstallSnapshotReply(peer string, args InstallSnapshotArgs, reply InstallSnapshotReply, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	// The map belongs to one leadership, and a node is the leader of a term
	// at most once, so this clears the entry only for the send it belongs to.
	if n.role == Leader && args.Term == n.currentTerm {
		s := n.snapshotSends[peer]
		s.outstanding = false
		n.snapshotSends[peer] = s
	}
	if errors.Is(err, errLocalSnapshot) {
		n.logger.Warn("cannot send a snapshot",
			"term", n.currentTerm, "role", n.role.String(), "peer", peer, "err", err)
		return
	}
	if err != nil {
		n.logger.Debug("InstallSnapshot failed",
			"term", n.currentTerm, "role", n.role.String(), "peer", peer, "args_term", args.Term, "err", err)
		return
	}
	if reply.Term > n.currentTerm {
		if err := n.updateTermAndVote(reply.Term, "", "peer", peer); err != nil {
			n.logger.Error("could not persist higher term from InstallSnapshot reply",
				"term", n.currentTerm, "role", n.role.String(), "peer", peer, "reply_term", reply.Term, "err", err)
		}
		return
	}
	if n.role != Leader || args.Term != n.currentTerm || reply.Term != n.currentTerm {
		return
	}
	n.noteReply(peer) // a refusal shows the peer is reachable too (checkquorum.go)
	index := args.Snapshot.LastIncludedIndex
	if !reply.Success {
		n.logger.Warn("peer did not install the snapshot",
			"term", n.currentTerm, "role", n.role.String(), "peer", peer, "snapshot_index", index)
		return
	}
	if index > n.matchIndex[peer] {
		n.matchIndex[peer] = index
	}
	if index+1 > n.nextIndex[peer] {
		n.nextIndex[peer] = index + 1
	}
	n.logger.Info("peer installed the snapshot",
		"term", n.currentTerm, "role", n.role.String(), "peer", peer, "snapshot_index", index,
		"next_index", n.nextIndex[peer])
	n.advanceCommitIndex()
	// Continue with the entries after the snapshot at once, rather than at
	// the next heartbeat, as after a refusal.
	if n.running() && n.nextIndex[peer] <= n.lastLogIndex() {
		n.sendAppendEntriesTo(peer)
	}
}
