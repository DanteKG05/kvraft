package raft_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Whole-cluster tests of snapshots and log compaction (#72). settle checks
// Election Safety, State Machine Safety and that each node's log matches its
// Persister's after every step.

const testThreshold = 4

// writer proposes numbered commands to a cluster.
type writer struct {
	c *cluster
	n int
}

func (w *writer) write(id string, count int) {
	w.c.t.Helper()
	for range count {
		w.n++
		w.c.propose(id, fmt.Sprintf("cmd%d", w.n))
	}
}

// writeUntilCompacted writes to leader, with a heartbeat after each write,
// until every node in ids has discarded its log through at least index. A
// node takes its snapshots on its apply goroutine, so the test cannot say at
// which write that happens.
func (w *writer) writeUntilCompacted(leader string, ids []string, index int) {
	w.c.t.Helper()
	compacted := func() bool {
		return !slices.ContainsFunc(ids, func(id string) bool { return w.c.nodes[id].BaseIndex() < index })
	}
	for deadline := time.Now().Add(10 * time.Second); !compacted(); {
		if time.Now().After(deadline) {
			w.c.t.Fatalf("not every one of %v compacted through index %d", ids, index)
		}
		w.write(leader, 1)
		w.c.fireNext()
	}
}

// checkSameState waits until every node has applied the leader's whole log
// and then checks that their state machines hold the same entries, one for
// every index.
func checkSameState(c *cluster, logs map[string]*appliedLog, leader raft.Status) {
	c.t.Helper()
	var last int
	c.fireUntil(100, "every node caught up", func() bool {
		s := c.nodes[leader.ID].Status()
		last = s.LastLogIndex
		return !slices.ContainsFunc(c.ids, func(id string) bool { return c.nodes[id].Status().CommitIndex != last })
	})
	for _, id := range c.ids {
		if err := c.waitApplied(id, last, leader.Term); err != nil {
			c.t.Fatalf("%s: %v", id, err)
		}
	}
	want := logs[leader.ID].get()
	if len(want) != last {
		c.t.Fatalf("%s applied %d entries, want %d", leader.ID, len(want), last)
	}
	for _, id := range c.ids {
		if got := logs[id].get(); !slices.Equal(got, want) {
			c.t.Errorf("%s holds %v, want %v", id, got, want)
		}
	}
}

// TestClusterNewLeaderSendsItsSnapshotToALaggingFollower cuts one follower off
// while the others write past several snapshots and discard entries it
// lacks. The leader is then cut off too, so the other follower, which
// compacted on its own, is elected and has to bring the lagging one up to
// date from its own snapshot (§7). Then every node is restarted and rebuilds
// the same state from its snapshot and the entries after it.
func TestClusterNewLeaderSendsItsSnapshotToALaggingFollower(t *testing.T) {
	for _, storage := range []struct {
		name string
		open func(*testing.T) persisterOpener
	}{{"memory", memoryStorage}, {"file", fileStorage}} {
		for seed := range uint64(restartSeeds) {
			t.Run(fmt.Sprintf("%s/seed %d", storage.name, seed), func(t *testing.T) {
				logs := make(map[string]*appliedLog)
				c := startCluster(t, 3, seed, nodeOptions{
					openPersister:     storage.open(t),
					snapshotThreshold: testThreshold,
					sm: func(id string) raft.StateMachine {
						logs[id] = &appliedLog{} // a new, empty one at every start
						return logs[id]
					},
				})
				w := &writer{c: c}
				first := c.electLeader()
				w.writeUntilCompacted(first.ID, c.ids, testThreshold)

				others := otherIDs(c.ids, first.ID)
				behind, g := others[0], others[1]
				held := c.nodes[behind].Status().LastLogIndex
				c.net.Partition([]string{behind}, otherIDs(c.ids, behind))
				w.write(first.ID, 3*testThreshold)
				// Both discard entries behind has not got, so that only a
				// snapshot can bring it up to date.
				w.writeUntilCompacted(first.ID, []string{first.ID, g}, held+1)

				// Only g can lead: the old leader is cut off, and behind's
				// log is not up to date (§5.4.1).
				c.net.Heal()
				c.net.Partition([]string{first.ID}, others)
				var next raft.Status
				c.fireUntil(100, g+" leading", func() bool {
					var ok bool
					next, ok = c.leaderAmong(others, first.Term)
					return ok
				})
				if next.ID != g {
					t.Fatalf("%s leads, want %s", next.ID, g)
				}
				c.fireUntil(100, behind+" caught up", func() bool {
					return c.nodes[behind].Status().CommitIndex >= c.nodes[g].Status().LastLogIndex
				})
				if base := c.nodes[behind].BaseIndex(); base <= held {
					t.Errorf("%s caught up with its log based at %d, want past the %d entries it had: it should have installed a snapshot",
						behind, base, held)
				}
				c.net.Heal()
				target := c.nodes[g].Status().LastLogIndex
				w.writeUntilCompacted(g, c.ids, target)
				checkSameState(c, logs, c.nodes[g].Status())

				for _, id := range c.ids {
					c.restart(id)
					s := c.nodes[id].Status()
					if s.LastApplied < target || len(logs[id].get()) != s.LastApplied {
						t.Errorf("%s restarted with LastApplied %d and %d restored entries, want at least %d",
							id, s.LastApplied, len(logs[id].get()), target)
					}
				}
				var last raft.Status
				c.fireUntil(100, "a leader after the restarts", func() bool {
					var ok bool
					last, ok = c.leaderAmong(c.ids, 0)
					return ok
				})
				w.write(last.ID, 2)
				checkSameState(c, logs, last)
			})
		}
	}
}
