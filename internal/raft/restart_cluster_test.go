package raft_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/transport"
)

// Crash-recovery tests on whole clusters (#34): a node is replaced by a new
// one over the same storage (cluster.restart), and the cluster has to
// keep the properties of Figure 3. settle checks Election Safety and State
// Machine Safety after every step, so every test here also checks that the
// restart never lets two leaders share a term or a committed entry be
// replaced.
//
// cluster.restart crashes a node and recovers it in the same step. The tests
// of a crash window, with the others running while a node is down, use crash
// and recover separately (#51).
//
// Each scenario runs over both Persisters. Over MemoryPersister it tests the
// restart logic alone. Over FilePersister the restarted node reads its term,
// vote and log back from the files (D015, D017), and settle reloads every
// node's log file after each step, including the truncations that replace
// conflicting entries. A restart here stops the node between two steps, so
// no write is ever cut short: torn files are the subject of the tests in
// logfile_test.go and persist_test.go, and killmidwrite_cluster_test.go kills
// nodes mid-write (D044).

// restartSeeds is how many seeds each restart test runs.
const restartSeeds = 5

// runRestartTest runs test once for each Persister and seed, as the subtest
// "<persister>/seed <n>", on a new cluster of size nodes.
func runRestartTest(t *testing.T, size int, test func(t *testing.T, c *cluster)) {
	t.Helper()
	for _, storage := range []struct {
		name string
		open func(*testing.T) persisterOpener
	}{
		{"memory", memoryStorage},
		{"file", fileStorage},
	} {
		t.Run(storage.name, func(t *testing.T) {
			for seed := range uint64(restartSeeds) {
				t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
					o := nodeOptions{openPersister: storage.open(t)}
					test(t, startCluster(t, size, seed, o))
				})
			}
		})
	}
}

// hasPrefix reports whether log starts with the commands want.
func hasPrefix(log []raft.LogEntry, want ...string) bool {
	got := commands(log)
	return len(got) >= len(want) && slices.Equal(got[:len(want)], want)
}

// TestClusterRestartedFollowerCatchesUp restarts a follower twice: once
// when it is up to date, to see that it keeps its log but not its commit
// index, and once while it is cut off from entries the others commit, to
// see that it catches up on what it missed.
func TestClusterRestartedFollowerCatchesUp(t *testing.T) {
	runRestartTest(t, 3, func(t *testing.T, c *cluster) {
		l := c.electLeader()
		f := otherIDs(c.ids, l.ID)[0]
		for _, cmd := range []string{"a", "b"} {
			c.propose(l.ID, cmd)
		}
		c.fireNext() // a heartbeat carries LeaderCommit 3 (the no-op, "a", "b") to the followers
		if s := c.nodes[f].Status(); s.CommitIndex != 3 {
			t.Fatalf("%s: CommitIndex = %d before the restart, want 3", f, s.CommitIndex)
		}

		// Restart while up to date: the log survives, the commit index does not.
		c.restart(f)
		if got := commands(c.nodes[f].Log()); !slices.Equal(got, []string{"", "a", "b"}) {
			t.Fatalf("%s restarted with log %v, want [\"\" a b], the no-op first", f, got)
		}
		if s := c.nodes[f].Status(); s.Role != raft.Follower || s.Term != l.Term || s.CommitIndex != 0 {
			t.Errorf("%s restarted with Status = %+v, want a follower in term %d with CommitIndex 0", f, s, l.Term)
		}

		// Restart while cut off from entries the other two commit.
		c.net.Partition([]string{f}, otherIDs(c.ids, f))
		c.propose(l.ID, "c")
		c.propose(l.ID, "d")
		if s := c.nodes[l.ID].Status(); s.CommitIndex != 5 {
			t.Fatalf("leader CommitIndex = %d, want 5: \"c\" and \"d\" are on a majority", s.CommitIndex)
		}
		c.restart(f)
		if got := commands(c.nodes[f].Log()); !slices.Equal(got, []string{"", "a", "b"}) {
			t.Fatalf("%s restarted with log %v, want [\"\" a b]: it missed \"c\" and \"d\"", f, got)
		}

		c.net.Heal()
		c.fireUntil(100, f+" caught up", func() bool {
			return c.nodes[f].Status().CommitIndex == 5
		})
		if got := commands(c.nodes[f].Log()); !slices.Equal(got, []string{"", "a", "b", "c", "d"}) {
			t.Errorf("%s caught up with log %v, want [\"\" a b c d]", f, got)
		}
	})
}

// TestClusterRestartedLeaderLosesRole restarts a leader in the middle of
// replicating an entry. Five nodes, so that a leader and one follower can
// hold an entry without being a majority: "a" and "b" are committed
// everywhere, then the leader proposes "x" and only one follower gets it.
// The restarted leader is a follower in the same term with "x" still in its
// log. The other three elect a new leader, whose log holds every committed
// entry and not "x", and after the heal "x" is replaced on both nodes that
// had it.
func TestClusterRestartedLeaderLosesRole(t *testing.T) {
	runRestartTest(t, 5, func(t *testing.T, c *cluster) {
		old := c.electLeader()
		for _, cmd := range []string{"a", "b"} {
			c.propose(old.ID, cmd)
		}
		c.fireNext() // a heartbeat carries LeaderCommit 3 to the followers

		others := otherIDs(c.ids, old.ID)
		buddy, majority := others[0], others[1:]
		c.net.Partition([]string{old.ID, buddy}, majority)
		if index := c.propose(old.ID, "x"); index != 4 {
			t.Fatalf("\"x\" got index %d, want 4", index)
		}
		if got := commands(c.nodes[buddy].Log()); !slices.Equal(got, []string{"", "a", "b", "x"}) {
			t.Fatalf("%s holds %v, want [\"\" a b x]: the test needs \"x\" on two nodes", buddy, got)
		}
		if s := c.nodes[old.ID].Status(); s.CommitIndex != 3 {
			t.Fatalf("old leader CommitIndex = %d, want 3: \"x\" is on two of five nodes", s.CommitIndex)
		}

		c.restart(old.ID)
		s := c.nodes[old.ID].Status()
		if s.Role != raft.Follower || s.Term != old.Term || s.VotedFor != old.VotedFor || s.LastLogIndex != 4 || s.CommitIndex != 0 {
			t.Fatalf("restarted leader: Status = %+v, want a follower in term %d that voted for %q, with its log of 4 entries and CommitIndex 0", s, old.Term, old.VotedFor)
		}
		if got := c.leaders(); len(got) != 0 {
			t.Fatalf("leaders after the restart = %+v, want none", got)
		}

		var next raft.Status
		c.fireUntil(100, "a new leader among "+fmt.Sprint(majority), func() bool {
			var ok bool
			next, ok = c.leaderAmong(majority, old.Term)
			return ok
		})
		if got := c.nodes[next.ID].Log(); !hasPrefix(got, "", "a", "b") {
			t.Fatalf("new leader %s has log %v, want it to start with every committed entry [\"\" a b]", next.ID, commands(got))
		}
		if got := commands(c.nodes[next.ID].Log()); slices.Contains(got, "x") {
			t.Fatalf("new leader %s holds \"x\", which only the old leader and %s had", next.ID, buddy)
		}

		c.net.Heal()
		final := c.converge()
		if !hasPrefix(final, "", "a", "b") {
			t.Errorf("final log %v, want it to start with [\"\" a b]", commands(final))
		}
		for _, id := range c.ids {
			if got := commands(c.nodes[id].Log()); slices.Contains(got, "x") {
				t.Errorf("%s still holds \"x\": %v", id, got)
			}
		}
	})
}

// TestClusterRestartedNodeKeepsItsVote restarts a follower that voted in
// the current term, then asks it for a vote in that term for a different
// candidate. Its log is as up to date as the candidate's, so only the rule
// that a node votes once per term (§5.2) can refuse. The control asks the
// same question of the candidate it voted for, which must be granted
// again, and of a higher term, which must be granted too, so a refusal
// above is not the node refusing everything.
func TestClusterRestartedNodeKeepsItsVote(t *testing.T) {
	runRestartTest(t, 3, func(t *testing.T, c *cluster) {
		l := c.electLeader()
		c.propose(l.ID, "a")

		// A follower that heard the leader's first AppendEntries before its
		// RequestVote has no vote to remember (see
		// TestClusterElectsOneLeader), so ask one that has.
		var f string
		for _, id := range otherIDs(c.ids, l.ID) {
			if c.nodes[id].Status().VotedFor != "" {
				f = id
				break
			}
		}
		if f == "" {
			t.Fatalf("no follower voted in term %d, so the test proves nothing", l.Term)
		}
		before := c.nodes[f].Status()
		// Any candidate but f itself and the one it voted for will do.
		rival := otherIDs(c.ids, f, before.VotedFor)
		if len(rival) == 0 {
			t.Fatalf("no candidate other than %s and %s to ask for a vote", f, before.VotedFor)
		}

		c.restart(f)
		after := c.nodes[f].Status()
		if after.Term != before.Term || after.VotedFor != before.VotedFor {
			t.Fatalf("%s restarted with (term, VotedFor) = (%d, %q), want (%d, %q)",
				f, after.Term, after.VotedFor, before.Term, before.VotedFor)
		}

		ask := func(term int, candidate string) bool {
			return c.nodes[f].HandleRequestVote(raft.RequestVoteArgs{
				Term:         term,
				CandidateID:  candidate,
				LastLogIndex: after.LastLogIndex,
				LastLogTerm:  after.LastLogTerm,
			}).VoteGranted
		}
		if ask(after.Term, rival[0]) {
			t.Errorf("%s granted %s a vote in term %d after restarting, having voted for %s there",
				f, rival[0], after.Term, after.VotedFor)
		}
		if !ask(after.Term, after.VotedFor) {
			t.Errorf("%s refused %s, the candidate it voted for, in term %d", f, after.VotedFor, after.Term)
		}
		if !ask(after.Term+1, rival[0]) {
			t.Errorf("%s refused %s a vote in the higher term %d", f, rival[0], after.Term+1)
		}
	})
}

// TestClusterCrashedFollowerCatchesUp keeps a follower down, with no
// partition, while the other two commit entries. The crashed node answers no
// RPC, and nothing that the leader sends reaches it. After recover it has
// the log it saved before the crash, and the leader brings it up to date.
func TestClusterCrashedFollowerCatchesUp(t *testing.T) {
	runRestartTest(t, 3, func(t *testing.T, c *cluster) {
		l := c.electLeader()
		f := otherIDs(c.ids, l.ID)[0]
		c.propose(l.ID, "a")

		c.crash(f)
		probe := c.net.Endpoint("probe")
		if _, err := probe.AppendEntries(context.Background(), f, raft.AppendEntriesArgs{Term: l.Term, LeaderID: l.ID}); !errors.Is(err, transport.ErrUnreachable) {
			t.Fatalf("AppendEntries to crashed %s: err = %v, want transport.ErrUnreachable", f, err)
		}
		if _, err := probe.RequestVote(context.Background(), f, raft.RequestVoteArgs{Term: l.Term + 1, CandidateID: "probe"}); !errors.Is(err, transport.ErrUnreachable) {
			t.Fatalf("RequestVote to crashed %s: err = %v, want transport.ErrUnreachable", f, err)
		}

		// The leader and the other follower are a majority without f.
		c.propose(l.ID, "b")
		c.propose(l.ID, "c")
		// Commit needs no timer: the proposals above already reached the follower
		// that is up. This fires the leader's next heartbeat, which fails at the
		// crashed node, to show that settle and the checks go on without it.
		c.fireNext()
		if s := c.nodes[l.ID].Status(); s.CommitIndex != 4 {
			t.Fatalf("leader CommitIndex = %d, want 4: \"b\" and \"c\" are on the leader and one follower", s.CommitIndex)
		}
		if got := commands(c.nodes[f].Log()); !slices.Equal(got, []string{"", "a"}) {
			t.Fatalf("crashed %s holds %v, want [\"\" a]: it should have missed \"b\" and \"c\"", f, got)
		}
		if got := c.leaders(); len(got) != 1 || got[0].ID != l.ID {
			t.Fatalf("leaders while %s is down = %+v, want only %s", f, got, l.ID)
		}

		c.recover(f)
		if got := commands(c.nodes[f].Log()); !slices.Equal(got, []string{"", "a"}) {
			t.Fatalf("%s recovered with log %v, want [\"\" a], what it saved before the crash", f, got)
		}
		c.fireUntil(100, f+" caught up", func() bool {
			return c.nodes[f].Status().CommitIndex == 4
		})
		if got := commands(c.nodes[f].Log()); !slices.Equal(got, []string{"", "a", "b", "c"}) {
			t.Errorf("%s caught up with log %v, want [\"\" a b c]", f, got)
		}
	})
}

// TestClusterCrashedLeaderIsReplaced crashes the leader. A crashed node is
// not a leader whatever its last Status says: the other two elect a new
// leader and commit with it, and the old one comes back as a follower that
// adopts the new leader's log.
func TestClusterCrashedLeaderIsReplaced(t *testing.T) {
	runRestartTest(t, 3, func(t *testing.T, c *cluster) {
		old := c.electLeader()
		c.propose(old.ID, "a")
		c.fireNext() // a heartbeat carries LeaderCommit 2 to the followers

		c.crash(old.ID)
		if s := c.nodes[old.ID].Status(); s.Role != raft.Leader {
			t.Fatalf("stopped %s has Role %v: the test needs a stale leader to show that leaders skips it", old.ID, s.Role)
		}
		if got := c.leaders(); len(got) != 0 {
			t.Fatalf("leaders after crashing %s = %+v, want none", old.ID, got)
		}

		rest := otherIDs(c.ids, old.ID)
		var next raft.Status
		c.fireUntil(100, "a new leader among "+fmt.Sprint(rest), func() bool {
			var ok bool
			next, ok = c.leaderAmong(rest, old.Term)
			return ok
		})
		c.propose(next.ID, "b")
		final := c.converge() // waits for the two running nodes only
		if !hasPrefix(final, "", "a") || !slices.Contains(commands(final), "b") {
			t.Fatalf("log of the new leader %s = %v, want [\"\" a ...] with \"b\"", next.ID, commands(final))
		}

		c.recover(old.ID)
		if s := c.nodes[old.ID].Status(); s.Role != raft.Follower {
			t.Fatalf("%s recovered as %v, want a follower", old.ID, s.Role)
		}
		if got := c.converge(); !sameLog(got, c.nodes[old.ID].Log()) {
			t.Errorf("%s ended with log %v, want the leader's %v", old.ID, commands(c.nodes[old.ID].Log()), commands(got))
		}
	})
}

// TestClusterCrashAndRecoverTrackRunningNodes checks that running leaves out
// a crashed node and takes it back once it has recovered.
func TestClusterCrashAndRecoverTrackRunningNodes(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.crash("n2")
	if got := c.running(); !slices.Equal(got, []string{"n1", "n3"}) {
		t.Errorf("running after crashing n2 = %v, want [n1 n3]", got)
	}
	c.recover("n2")
	if got := c.running(); !slices.Equal(got, []string{"n1", "n2", "n3"}) {
		t.Errorf("running after recovering n2 = %v, want all three", got)
	}
}
