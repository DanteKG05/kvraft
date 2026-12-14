package raft_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// TestClusterFollowerContinuesFromInstalledSnapshot cuts a follower off while
// the others write past several snapshots, hands it the leader's snapshot by
// InstallSnapshot, which no leader sends by itself yet (#83), and checks that
// AppendEntries carries on from there and that all three end in the same
// state, also after the follower restarts.
func TestClusterFollowerContinuesFromInstalledSnapshot(t *testing.T) {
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
				last := c.nodes[leader.ID].Status().LastLogIndex
				if err := c.waitApplied(leader.ID, last, leader.Term); err != nil {
					t.Fatal(err)
				}
				snap, err := open(leader.ID).LoadSnapshot()
				if err != nil {
					t.Fatal(err)
				}
				if snap.LastIncludedIndex <= held {
					t.Fatalf("the leader's snapshot ends at %d, but %s already has %d entries",
						snap.LastIncludedIndex, behind, held)
				}

				c.net.Heal()
				reply, err := c.net.Endpoint(leader.ID).InstallSnapshot(context.Background(), behind,
					raft.InstallSnapshotArgs{Term: leader.Term, LeaderID: leader.ID, Snapshot: snap})
				if err != nil || !reply.Success {
					t.Fatalf("InstallSnapshot = (%+v, %v), want success", reply, err)
				}
				if s := c.nodes[behind].Status(); s.LastApplied != snap.LastIncludedIndex {
					t.Fatalf("%s = %+v, want LastApplied %d", behind, s, snap.LastIncludedIndex)
				}
				w.write(leader.ID, testThreshold)
				checkSameState(c, logs, c.nodes[leader.ID].Status())
				if base := c.nodes[behind].BaseIndex(); base < snap.LastIncludedIndex {
					t.Errorf("%s's log starts after %d, want at least %d", behind, base, snap.LastIncludedIndex)
				}

				c.restart(behind)
				w.write(leader.ID, 1)
				checkSameState(c, logs, c.nodes[leader.ID].Status())
			})
		}
	}
}
