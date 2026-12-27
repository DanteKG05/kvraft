package raft_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Multi-node tests of ReadBarrier (D021), on the cluster harness in
// election_cluster_test.go.

// startBarrier runs ReadBarrier on node id, a leader, on a goroutine of its
// own and returns once the barrier's entry is in the node's log; the result
// arrives on the channel. Waiting for the entry matters: Propose starts the
// RPCs for it, which must not race with a later settle (see WaitForRPCs).
func (c *cluster) startBarrier(id string) <-chan error {
	c.t.Helper()
	before := c.nodes[id].Status().LastLogIndex
	done := make(chan error, 1)
	go func() { done <- c.barrier(id, 10*time.Second) }()
	for deadline := time.Now().Add(10 * time.Second); c.nodes[id].Status().LastLogIndex == before; {
		if time.Now().After(deadline) {
			c.t.Fatalf("the barrier never reached %s's log", id)
		}
		time.Sleep(time.Millisecond) // only the poll interval
	}
	return done
}

// barrier runs ReadBarrier on node id, giving up after timeout.
func (c *cluster) barrier(id string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return c.nodes[id].ReadBarrier(ctx)
}

// TestClusterReadBarrierOnADeposedLeader cuts the leader off, stalls it, and
// lets the others elect a new one, which commits a write. The old leader still
// calls itself leader (a leader that ran would have stepped down for lack of
// replies, D041, so this is a leader whose process was paused), but its
// barrier cannot commit, so it never lets a read miss that write; once the
// partition heals, a barrier still waiting there ends with ErrEntryReplaced.
func TestClusterReadBarrierOnADeposedLeader(t *testing.T) {
	for seed := range uint64(5) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c, logs := newAppliedCluster(t, 3, seed)
			old := c.electLeader()
			rest := otherIDs(c.ids, old.ID)
			c.stall(old.ID)
			c.net.Partition([]string{old.ID}, rest)

			var next raft.Status
			c.fireUntil(100, "a new leader among "+fmt.Sprint(rest), func() bool {
				var ok bool
				next, ok = c.leaderAmong(rest, old.Term)
				return ok
			})
			index := c.propose(next.ID, "new")
			if err := c.waitApplied(next.ID, index, next.Term); err != nil {
				t.Fatal(err)
			}

			if s := c.nodes[old.ID].Status(); s.Role != raft.Leader {
				t.Fatalf("the cut-off node is %v, want it to still call itself leader", s.Role)
			}
			if err := c.barrier(old.ID, 20*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("ReadBarrier on the deposed leader = %v, want context.DeadlineExceeded", err)
			}
			if err := c.barrier(next.ID, 10*time.Second); err != nil {
				t.Errorf("ReadBarrier on the new leader = %v, want nil", err)
			}
			if got := logs[next.ID].get(); !slices.Contains(got, appliedEntry{index, "new"}) {
				t.Errorf("the new leader applied %v, want it to include the write", got)
			}

			// Pending before the old leader hears of the new term, or it
			// would be refused instead of replaced.
			waiter := c.startBarrier(old.ID)
			c.net.Heal()
			c.converge()
			if err := <-waiter; !errors.Is(err, raft.ErrEntryReplaced) {
				t.Errorf("ReadBarrier pending across the heal = %v, want ErrEntryReplaced", err)
			}
		})
	}
}

// TestClusterReadBarrierOnANewLeader is the case §8 warns about: a new
// leader holds a committed write that it does not yet know is committed.
// While it cannot commit an entry of its own term, its state machine lacks
// the write and the barrier must not pass; once it can, the barrier passes
// with the write applied.
func TestClusterReadBarrierOnANewLeader(t *testing.T) {
	c, logs := newAppliedCluster(t, 3, 1)
	old := c.electLeader()
	rest := otherIDs(c.ids, old.ID)
	// The followers store the write, which lets the leader commit it, but
	// never hear that it committed.
	index := c.propose(old.ID, "acked")
	if err := c.waitApplied(old.ID, index, old.Term); err != nil {
		t.Fatal(err)
	}

	c.setDrop(func(string, raft.AppendEntriesArgs) bool { return true })
	c.net.Partition([]string{old.ID}, rest)
	var next raft.Status
	c.fireUntil(100, "a new leader among "+fmt.Sprint(rest), func() bool {
		var ok bool
		next, ok = c.leaderAmong(rest, old.Term)
		return ok
	})
	if s := c.nodes[next.ID].Status(); s.CommitIndex >= index {
		t.Fatalf("new leader's CommitIndex = %d, want below %d for this test to mean anything", s.CommitIndex, index)
	}
	if err := c.barrier(next.ID, 20*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReadBarrier before anything of the new term committed = %v, want context.DeadlineExceeded", err)
	}

	c.setDrop(nil)
	waiter := c.startBarrier(next.ID)
	var err error
	c.fireUntil(100, "the barrier to end", func() bool {
		select {
		case err = <-waiter:
			return true
		default:
			return false
		}
	})
	if err != nil {
		t.Fatalf("ReadBarrier once the new leader can commit = %v, want nil", err)
	}
	if got := logs[next.ID].get(); !slices.Contains(got, appliedEntry{index, "acked"}) {
		t.Errorf("new leader applied %v, want it to include the write", got)
	}
}
