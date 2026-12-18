package raft_test

import (
	"fmt"
	"testing"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// TestClusterLeaderBringsAFollowerUpWithItsSnapshot cuts a follower off while
// the others write past several snapshots and discard entries it lacks. When
// the partition heals the leader sends it its snapshot by InstallSnapshot,
// through a network that loses some messages (the snapshot or its reply may be
// among them, and the leader then sends it again), and AppendEntries carries
// on from there. All three end in the same state, also after the follower
// restarts.
//
// Lost heartbeats can move leadership during the lossy phase. The later
// writes then go to whichever node leads once the loss stops, and that node,
// not the first leader, brings the others up to date, so the test asserts the
// final state and not which node sent the snapshot.
func TestClusterLeaderBringsAFollowerUpWithItsSnapshot(t *testing.T) {
	for _, storage := range []struct {
		name string
		open func(*testing.T) persisterOpener
	}{{"memory", memoryStorage}, {"file", fileStorage}} {
		for seed := range uint64(restartSeeds) {
			t.Run(fmt.Sprintf("%s/seed %d", storage.name, seed), func(t *testing.T) {
				logs := make(map[string]*appliedLog)
				open := storage.open(t)
				c := startCluster(t, 3, seed, nodeOptions{
					openPersister:     open,
					snapshotThreshold: testThreshold,
					sm: func(id string) raft.StateMachine {
						logs[id] = &appliedLog{}
						return logs[id]
					},
				})
				w := &writer{c: c}
				leader := c.electLeader()
				w.write(leader.ID, 2)

				behind := otherIDs(c.ids, leader.ID)[0]
				held := c.nodes[behind].Status().LastLogIndex
				c.net.Partition([]string{behind}, otherIDs(c.ids, behind))
				w.write(leader.ID, 3*testThreshold)
				w.writeUntilCompacted(leader.ID, []string{leader.ID}, held+1)
				snap, err := open(leader.ID).LoadSnapshot()
				if err != nil {
					t.Fatal(err)
				}
				if snap.LastIncludedIndex <= held {
					t.Fatalf("the leader's snapshot ends at %d, but %s already has %d entries",
						snap.LastIncludedIndex, behind, held)
				}

				c.net.Heal()
				c.net.SetDropRate(0.3)
				c.fireUntil(200, behind+" installed a snapshot", func() bool {
					return c.nodes[behind].Status().LastApplied >= snap.LastIncludedIndex
				})
				c.net.SetDropRate(0)
				// Which messages are lost depends on scheduling (D006), so
				// lost heartbeats may have moved leadership: write to the
				// node that leads now, not the one found before the loss.
				current := c.currentLeader()
				if current.ID != leader.ID {
					t.Logf("leadership moved from %s to %s during the lossy phase", leader.ID, current.ID)
				}
				w.write(current.ID, testThreshold)
				checkSameState(c, logs, c.nodes[current.ID].Status())
				if base := c.nodes[behind].BaseIndex(); base <= held {
					t.Errorf("%s's log starts after %d, want past the %d entries it had", behind, base, held)
				}

				// behind may be the leader by now; if so, the others elect
				// another one while it restarts.
				c.restart(behind)
				current = c.currentLeader()
				w.write(current.ID, 1)
				checkSameState(c, logs, c.nodes[current.ID].Status())
			})
		}
	}
}

// currentLeader fires timers until exactly one node leads and every node is in
// its term, and returns that leader. electLeader alone could return a leader
// that is about to be deposed: one that a candidate of a higher term, which
// has not won yet, has not reached.
func (c *cluster) currentLeader() raft.Status {
	c.t.Helper()
	var leader raft.Status
	c.fireUntil(100, "one leader that every node is following", func() bool {
		leaders := c.leaders()
		if len(leaders) != 1 {
			return false
		}
		leader = leaders[0]
		for _, id := range c.ids {
			if c.nodes[id].Status().Term != leader.Term {
				return false
			}
		}
		return true
	})
	return leader
}
