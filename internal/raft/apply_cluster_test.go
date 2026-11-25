package raft_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Multi-node tests of the apply loop and WaitApplied (#8), on the cluster
// harness in election_cluster_test.go.

// appliedEntry is one Apply call.
type appliedEntry struct {
	index int
	cmd   string
}

// appliedLog is a state machine that records what it is given.
type appliedLog struct {
	mu      sync.Mutex
	entries []appliedEntry
}

func (a *appliedLog) Apply(index int, command []byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries = append(a.entries, appliedEntry{index, string(command)})
}

func (a *appliedLog) get() []appliedEntry {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.entries)
}

// newAppliedCluster is newCluster with an appliedLog on every node,
// returned by node ID.
func newAppliedCluster(t *testing.T, size int, seed uint64) (*cluster, map[string]*appliedLog) {
	t.Helper()
	logs := make(map[string]*appliedLog)
	for i := 1; i <= size; i++ {
		logs[fmt.Sprintf("n%d", i)] = &appliedLog{}
	}
	c := newClusterWith(t, size, seed, func(id string) raft.StateMachine { return logs[id] })
	return c, logs
}

// waitApplied waits, with a deadline that only a hang reaches, until node
// id has applied the entry at index with term.
func (c *cluster) waitApplied(id string, index, term int) error {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return c.nodes[id].WaitApplied(ctx, index, term)
}

// TestClusterAppliesEntriesOnEveryNode checks the apply rule on whole
// clusters: every node applies every committed entry once and in order,
// the leader as soon as it commits and the followers once a heartbeat
// carries the new commit index.
func TestClusterAppliesEntriesOnEveryNode(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := range uint64(5) {
			t.Run(fmt.Sprintf("%d nodes, seed %d", size, seed), func(t *testing.T) {
				c, logs := newAppliedCluster(t, size, seed)
				l := c.electLeader()
				var want []appliedEntry
				for i := 1; i <= 5; i++ {
					cmd := fmt.Sprintf("cmd%d", i)
					c.propose(l.ID, cmd)
					want = append(want, appliedEntry{i, cmd})
				}
				if err := c.waitApplied(l.ID, 5, l.Term); err != nil {
					t.Fatalf("leader %s: %v", l.ID, err)
				}

				c.fireNext() // the next heartbeat carries LeaderCommit 5
				for _, id := range c.ids {
					if err := c.waitApplied(id, 5, l.Term); err != nil {
						t.Fatalf("%s: %v", id, err)
					}
					if got := logs[id].get(); !slices.Equal(got, want) {
						t.Errorf("%s applied %v, want %v", id, got, want)
					}
					s := c.nodes[id].Status()
					if s.LastApplied != 5 || s.CommitIndex != 5 {
						t.Errorf("%s: Status = %+v, want LastApplied and CommitIndex 5", id, s)
					}
					if s.LeaderID != l.ID {
						t.Errorf("%s: LeaderID = %q, want %q", id, s.LeaderID, l.ID)
					}
				}
			})
		}
	}
}

// TestClusterWaitAppliedReplacedEntry follows a write that a deposed
// leader accepted but could not commit. While the leader is cut off its
// WaitApplied can only time out. The rest of the cluster elects a new
// leader that commits another command at the same index; once the
// partition heals, the old leader's entry is overwritten, its waiting
// WaitApplied ends with ErrEntryReplaced, and the lost command is never
// applied anywhere.
func TestClusterWaitAppliedReplacedEntry(t *testing.T) {
	for seed := range uint64(5) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c, logs := newAppliedCluster(t, 3, seed)
			old := c.electLeader()
			rest := otherIDs(c.ids, old.ID)
			c.net.Partition([]string{old.ID}, rest)

			lostIndex := c.propose(old.ID, "lost")
			short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			if err := c.nodes[old.ID].WaitApplied(short, lostIndex, old.Term); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("WaitApplied while cut off = %v, want context.DeadlineExceeded", err)
			}
			waiter := make(chan error, 1)
			go func() { waiter <- c.waitApplied(old.ID, lostIndex, old.Term) }()

			var next raft.Status
			c.fireUntil(100, "a new leader among "+fmt.Sprint(rest), func() bool {
				var ok bool
				next, ok = c.leaderAmong(rest, old.Term)
				return ok
			})
			if index := c.propose(next.ID, "won"); index != lostIndex {
				t.Fatalf("\"won\" got index %d, want %d, the index of \"lost\"", index, lostIndex)
			}

			c.net.Heal()
			c.converge()
			if err := <-waiter; !errors.Is(err, raft.ErrEntryReplaced) {
				t.Errorf("WaitApplied on the old leader = %v, want ErrEntryReplaced", err)
			}
			if err := c.waitApplied(old.ID, lostIndex, next.Term); err != nil {
				t.Errorf("WaitApplied for the new leader's entry on the old leader = %v, want nil", err)
			}
			for _, id := range c.ids {
				// Applying is asynchronous, so wait for every node before
				// looking at what it applied.
				if err := c.waitApplied(id, lostIndex, next.Term); err != nil {
					t.Fatalf("%s: %v", id, err)
				}
				got := logs[id].get()
				for _, e := range got {
					if e.cmd == "lost" {
						t.Errorf("%s applied \"lost\"", id)
					}
				}
				if first := got[0]; first != (appliedEntry{lostIndex, "won"}) {
					t.Errorf("%s applied %v first, want \"won\" at index %d", id, first, lostIndex)
				}
			}
		})
	}
}
