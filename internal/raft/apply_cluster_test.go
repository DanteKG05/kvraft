package raft_test

import (
	"context"
	"encoding/json"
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

// appliedRecord is appliedEntry as it appears in a snapshot.
type appliedRecord struct {
	Index int
	Cmd   string
}

func (a *appliedLog) Snapshot() []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	records := make([]appliedRecord, len(a.entries))
	for i, e := range a.entries {
		records[i] = appliedRecord{e.index, e.cmd}
	}
	data, err := json.Marshal(records)
	if err != nil {
		panic(err)
	}
	return data
}

func (a *appliedLog) Restore(data []byte) error {
	var records []appliedRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries = nil
	for _, r := range records {
		a.entries = append(a.entries, appliedEntry{r.Index, r.Cmd})
	}
	return nil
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
// carries the new commit index. The first entry is the leader's no-op
// (D018), which the state machine sees as an empty command.
func TestClusterAppliesEntriesOnEveryNode(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := range uint64(5) {
			t.Run(fmt.Sprintf("%d nodes, seed %d", size, seed), func(t *testing.T) {
				c, logs := newAppliedCluster(t, size, seed)
				l := c.electLeader()
				want := []appliedEntry{{1, ""}}
				for i := 1; i <= 5; i++ {
					cmd := fmt.Sprintf("cmd%d", i)
					c.propose(l.ID, cmd)
					want = append(want, appliedEntry{i + 1, cmd})
				}
				if err := c.waitApplied(l.ID, 6, l.Term); err != nil {
					t.Fatalf("leader %s: %v", l.ID, err)
				}

				c.fireNext() // the next heartbeat carries LeaderCommit 6
				for _, id := range c.ids {
					if err := c.waitApplied(id, 6, l.Term); err != nil {
						t.Fatalf("%s: %v", id, err)
					}
					if got := logs[id].get(); !slices.Equal(got, want) {
						t.Errorf("%s applied %v, want %v", id, got, want)
					}
					s := c.nodes[id].Status()
					if s.LastApplied != 6 || s.CommitIndex != 6 {
						t.Errorf("%s: Status = %+v, want LastApplied and CommitIndex 6", id, s)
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
// leader, whose no-op (D018) takes the index of the lost entry, and that
// leader commits another command after it; once the partition heals, the
// old leader's entry is overwritten, its waiting WaitApplied ends with
// ErrEntryReplaced, and the lost command is never applied anywhere.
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
			if index := c.propose(next.ID, "won"); index != lostIndex+1 {
				t.Fatalf("\"won\" got index %d, want %d, after the new leader's no-op at the index of \"lost\"", index, lostIndex+1)
			}

			c.net.Heal()
			c.converge()
			if err := <-waiter; !errors.Is(err, raft.ErrEntryReplaced) {
				t.Errorf("WaitApplied on the old leader = %v, want ErrEntryReplaced", err)
			}
			if err := c.waitApplied(old.ID, lostIndex, next.Term); err != nil {
				t.Errorf("WaitApplied for the new leader's no-op on the old leader = %v, want nil", err)
			}
			for _, id := range c.ids {
				// Applying is asynchronous, so wait for every node before
				// looking at what it applied.
				if err := c.waitApplied(id, lostIndex+1, next.Term); err != nil {
					t.Fatalf("%s: %v", id, err)
				}
				got := logs[id].get()
				for _, e := range got {
					if e.cmd == "lost" {
						t.Errorf("%s applied \"lost\"", id)
					}
				}
				// Index 1 is the old leader's no-op; the new leader's no-op
				// and "won" follow at the index of "lost" and the next.
				if want := []appliedEntry{{1, ""}, {lostIndex, ""}, {lostIndex + 1, "won"}}; !slices.Equal(got[:3], want) {
					t.Errorf("%s applied %v first, want %v", id, got[:3], want)
				}
			}
		})
	}
}
