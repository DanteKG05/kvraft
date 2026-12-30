package raft

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// Single-node tests of CheckQuorum (D041): a leader steps down when a
// majority has not answered it for an election timeout. newLeader's node has
// ElectionTimeout 100ms, so its heartbeat interval is 100ms/3, and the leader
// checks at every heartbeat tick, before it sends the round. The multi-node
// tests are in oneway_cluster_test.go and heartbeat_cluster_test.go.

// errNoReply is what a scripted peer that is not answering returns.
var errNoReply = errors.New("test: peer not answering")

// answeringOnly answers the heartbeats of the named peers with a success and
// fails those of every other peer.
func answeringOnly(peers ...string) func(context.Context, string, AppendEntriesArgs) (AppendEntriesReply, error) {
	return func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if !slices.Contains(peers, peer) {
			return AppendEntriesReply{}, errNoReply
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}
}

// tick advances the clock by one heartbeat interval, which runs the leader's
// heartbeat timer once, and waits for the round it sent.
func tick(n *Node, clock interface{ Advance(time.Duration) }) {
	clock.Advance(n.heartbeatInterval)
	n.WaitForRPCs()
}

// TestLeaderStepsDownAnElectionTimeoutAfterTheLastReply: no peer ever
// answers. The leader has the election timeout from the moment it won, which
// is three heartbeat intervals less a nanosecond's rounding, so it leads
// through the third tick and is a follower at the fourth. It keeps its term
// and its vote and knows no leader, and it sends no more heartbeats of that
// term.
func TestLeaderStepsDownAnElectionTimeoutAfterTheLastReply(t *testing.T) {
	n, tr, p, clock := newLeader(t, answeringOnly())
	for i := 1; i <= 3; i++ {
		tick(n, clock)
		if s := n.Status(); s.Role != Leader {
			t.Fatalf("after %d heartbeat intervals Status = %+v, want still leader: the election timeout has not passed", i, s)
		}
	}
	tick(n, clock)
	s := n.Status()
	if s.Role != Follower || s.Term != 1 || s.VotedFor != "n1" || s.LeaderID != "" {
		t.Fatalf("after 4 heartbeat intervals Status = %+v, want a follower of term 1 that voted for itself and knows no leader", s)
	}
	if got, _ := p.LoadState(); got != (PersistentState{CurrentTerm: 1, VotedFor: "n1"}) {
		t.Errorf("persisted %+v, want term 1 and the vote for n1 as they were", got)
	}
	n.mu.Lock()
	if n.nextIndex != nil || n.matchIndex != nil || n.lastReply != nil || n.appendInFlight != nil || n.leaderCtx != nil {
		t.Error("a leader that stepped down kept its leader state")
	}
	n.mu.Unlock()
	if _, _, ok := n.Propose([]byte("x")); ok {
		t.Error("Propose on a node that stepped down returned ok, want false")
	}

	sent := len(tr.appendEntriesSent())
	clock.Advance(n.heartbeatInterval) // the heartbeat timer is gone
	n.WaitForRPCs()
	for _, args := range tr.appendEntriesSent()[sent:] {
		if args.Term == 1 {
			t.Errorf("a heartbeat of term 1 was sent after stepping down: %+v", args)
		}
	}
}

// TestLeaderWaitsAnElectionTimeoutAfterTheLastReply: the peers answer for the
// first few rounds and then stop. The leader steps down an election timeout
// after the last answer, not after the election.
func TestLeaderWaitsAnElectionTimeoutAfterTheLastReply(t *testing.T) {
	var silent atomic.Bool
	n, _, _, clock := newLeader(t, func(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if silent.Load() {
			return AppendEntriesReply{}, errNoReply
		}
		return acceptAll(ctx, peer, args)
	})
	for range 5 {
		tick(n, clock)
	}
	silent.Store(true) // the round sent at the next tick is the first one unanswered
	// The last answers came to the round sent at tick 5, so they are 3
	// intervals old at tick 8 and 4 at tick 9.
	for i := 6; i <= 8; i++ {
		tick(n, clock)
		if s := n.Status(); s.Role != Leader {
			t.Fatalf("at tick %d Status = %+v, want still leader: the last reply is not an election timeout old", i, s)
		}
	}
	tick(n, clock)
	if s := n.Status(); s.Role != Follower || s.Term != 1 {
		t.Errorf("at tick 9 Status = %+v, want a follower of term 1", s)
	}
}

// TestLeaderNeedsAMajorityCountingItself: the leader steps down unless the
// peers that answer, with itself, are a majority of the cluster.
func TestLeaderNeedsAMajorityCountingItself(t *testing.T) {
	for _, tc := range []struct {
		name      string
		peers     []string
		answering []string
		leads     bool
	}{
		{"3 nodes, both answer", []string{"n2", "n3"}, []string{"n2", "n3"}, true},
		{"3 nodes, one answers", []string{"n2", "n3"}, []string{"n3"}, true},
		{"3 nodes, none answers", []string{"n2", "n3"}, nil, false},
		{"5 nodes, two answer", []string{"n2", "n3", "n4", "n5"}, []string{"n2", "n5"}, true},
		{"5 nodes, one answers", []string{"n2", "n3", "n4", "n5"}, []string{"n4"}, false},
		{"2 nodes, the peer answers", []string{"n2"}, []string{"n2"}, true},
		{"2 nodes, the peer does not", []string{"n2"}, nil, false},
		{"1 node", nil, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := &scriptedTransport{vote: grantAll, appendEntries: answeringOnly(tc.answering...)}
			n, clock := newTimedNode(t, tc.peers, tr, &MemoryPersister{})
			fire(t, n, clock)
			if s := n.Status(); s.Role != Leader || s.Term != 1 {
				t.Fatalf("Status = %+v, want leader of term 1", s)
			}
			for range 30 {
				tick(n, clock)
			}
			s := n.Status()
			if tc.leads && (s.Role != Leader || s.Term != 1) {
				t.Errorf("Status = %+v, want still leader of term 1", s)
			}
			if !tc.leads && s.Role == Leader && s.Term == 1 {
				t.Errorf("Status = %+v, want it to have stepped down", s)
			}
		})
	}
}

// TestRefusalsAndSnapshotRepliesKeepALeader: a peer that answers shows that it
// is connected, whatever it thinks of the entries; one whose reply is of a
// lower term, as when it could not save the leader's term, shows nothing.
func TestRefusalsAndSnapshotRepliesKeepALeader(t *testing.T) {
	t.Run("refusals count", func(t *testing.T) {
		n, _, _, clock := newLeader(t, func(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
			return AppendEntriesReply{Term: args.Term, Success: false}, nil
		})
		for range 30 {
			tick(n, clock)
		}
		if s := n.Status(); s.Role != Leader || s.Term != 1 {
			t.Errorf("Status = %+v, want still leader of term 1", s)
		}
	})
	t.Run("replies of a lower term do not", func(t *testing.T) {
		n, _, _, clock := newLeader(t, func(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
			return AppendEntriesReply{Term: args.Term - 1}, nil
		})
		for range 4 {
			tick(n, clock)
		}
		if s := n.Status(); s.Role != Follower || s.Term != 1 {
			t.Errorf("Status = %+v, want a follower of term 1", s)
		}
	})
	t.Run("InstallSnapshot replies count, even a refusal", func(t *testing.T) {
		n, _, _, clock := newLeader(t, answeringOnly())
		args := InstallSnapshotArgs{Term: 1, LeaderID: "n1", Snapshot: Snapshot{LastIncludedIndex: 1, LastIncludedTerm: 1}}
		for range 30 {
			n.handleInstallSnapshotReply("n2", args, InstallSnapshotReply{Term: 1, Success: false}, nil)
			tick(n, clock)
		}
		if s := n.Status(); s.Role != Leader || s.Term != 1 {
			t.Errorf("Status = %+v, want still leader of term 1", s)
		}
	})
	t.Run("a failed RPC does not", func(t *testing.T) {
		n, _, _, clock := newLeader(t, answeringOnly())
		args := InstallSnapshotArgs{Term: 1, LeaderID: "n1", Snapshot: Snapshot{LastIncludedIndex: 1, LastIncludedTerm: 1}}
		for range 4 {
			n.handleInstallSnapshotReply("n2", args, InstallSnapshotReply{}, errNoReply)
			tick(n, clock)
		}
		if s := n.Status(); s.Role != Follower {
			t.Errorf("Status = %+v, want a follower", s)
		}
	})
}

// TestReplyOfAnEarlierLeadershipDoesNotCount: a reply that arrives after the
// node stepped down and was elected again, to a request of the first term,
// must not make the new leadership look answered.
func TestReplyOfAnEarlierLeadershipDoesNotCount(t *testing.T) {
	n, _, _, clock := newLeader(t, answeringOnly())
	for range 4 {
		tick(n, clock)
	}
	if s := n.Status(); s.Role != Follower {
		t.Fatalf("Status = %+v, want a follower", s)
	}
	// The election timer wins term 2 (the scripted transport grants every vote).
	for n.Status().Role != Leader {
		fire(t, n, clock)
	}
	term := n.Status().Term
	n.mu.Lock()
	before := replyTimes(n.lastReply)
	n.mu.Unlock()
	clock.Advance(10 * time.Millisecond)
	late := AppendEntriesArgs{Term: 1, LeaderID: "n1"}
	n.handleAppendEntriesReply("n2", late, AppendEntriesReply{Term: 1, Success: true}, nil)
	n.mu.Lock()
	after := replyTimes(n.lastReply)
	n.mu.Unlock()
	if !slices.Equal(before, after) {
		t.Errorf("the reply to a request of term 1 moved lastReply in term %d: %v -> %v", term, before, after)
	}
}

// replyTimes lists a lastReply map's times as nanoseconds, in peer order, for
// comparison.
func replyTimes(m map[string]time.Time) []int64 {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]int64, 0, len(keys))
	for _, k := range keys {
		out = append(out, m[k].UnixNano())
	}
	return out
}
