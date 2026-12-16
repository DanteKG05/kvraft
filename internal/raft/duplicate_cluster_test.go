package raft_test

import (
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Cluster tests over a network that delivers requests twice, the second time
// behind a later request (transport.Network.SetDuplicateRate, DECISIONS.md
// D031). settle checks Election Safety and State Machine Safety after every
// step, as in every cluster test.

// repeatCounter passes a node's RPCs through and counts the AppendEntries
// with entries that the node has been given before. Heartbeats are left out:
// a leader sends identical ones without any help from the network.
type repeatCounter struct {
	*raft.Node

	mu      sync.Mutex
	seen    map[string]bool
	repeats int
}

func (r *repeatCounter) HandleAppendEntries(args raft.AppendEntriesArgs) raft.AppendEntriesReply {
	if len(args.Entries) > 0 {
		key := fmt.Sprintf("%v", args)
		r.mu.Lock()
		if r.seen[key] {
			r.repeats++
		}
		r.seen[key] = true
		r.mu.Unlock()
	}
	return r.Node.HandleAppendEntries(args)
}

// TestClusterToleratesDuplicates replicates through two leader changes while
// requests are delivered twice. The first leader is cut off with a command it
// cannot commit, so its log has to be truncated when it returns, while old
// requests keep arriving behind new ones. Every node must end with the same
// log, holding the committed commands once each and in order, and apply it
// once.
func TestClusterToleratesDuplicates(t *testing.T) {
	for _, rate := range []float64{0.5, 1} {
		for seed := range uint64(10) {
			t.Run(fmt.Sprintf("rate %v, seed %d", rate, seed), func(t *testing.T) {
				c, logs := newAppliedCluster(t, 3, seed)
				counters := make(map[string]*repeatCounter)
				for _, id := range c.ids {
					counters[id] = &repeatCounter{Node: c.nodes[id], seen: make(map[string]bool)}
					c.net.Register(id, counters[id])
				}
				c.net.SetDuplicateRate(rate)

				old := c.electLeader()
				c.propose(old.ID, "a")
				c.propose(old.ID, "b")

				rest := otherIDs(c.ids, old.ID)
				c.net.Partition([]string{old.ID}, rest)
				c.propose(old.ID, "lost")
				var next raft.Status
				c.fireUntil(100, "a leader among "+fmt.Sprint(rest), func() bool {
					var ok bool
					next, ok = c.leaderAmong(rest, old.Term)
					return ok
				})
				c.propose(next.ID, "c")
				c.propose(next.ID, "d")

				c.net.Heal()
				c.converge()
				last := c.electLeader()
				c.propose(last.ID, "e")
				c.propose(last.ID, "f")
				final := c.converge()

				got := slices.DeleteFunc(commands(final), func(cmd string) bool { return cmd == "" })
				if want := []string{"a", "b", "c", "d", "e", "f"}; !slices.Equal(got, want) {
					t.Errorf("final log holds commands %v, want %v", got, want)
				}
				var applied []appliedEntry
				for i, e := range final {
					applied = append(applied, appliedEntry{i + 1, string(e.Command)})
				}
				repeats := 0
				for _, id := range c.ids {
					if err := c.waitApplied(id, len(final), final[len(final)-1].Term); err != nil {
						t.Fatalf("%s: %v", id, err)
					}
					if got := logs[id].get(); !slices.Equal(got, applied) {
						t.Errorf("%s applied %v, want %v", id, got, applied)
					}
					counters[id].mu.Lock()
					repeats += counters[id].repeats
					counters[id].mu.Unlock()
				}
				// At rate 0.5 which request is duplicated depends on the order
				// of the leader's parallel sends (D006), so only rate 1
				// guarantees that some entries arrived twice.
				if rate == 1 && repeats == 0 {
					t.Error("no node was given the same entries twice; the test exercised no duplicates")
				}
			})
		}
	}
}

// TestClusterInstallsSnapshotWithDuplicates brings a follower up to date by
// InstallSnapshot while every request is delivered twice, so copies of the
// InstallSnapshot, and of requests older than it, reach the follower after it
// has moved on.
func TestClusterInstallsSnapshotWithDuplicates(t *testing.T) {
	for seed := range uint64(restartSeeds) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			logs := make(map[string]*appliedLog)
			c := startCluster(t, 3, seed, nodeOptions{
				snapshotThreshold: testThreshold,
				sm: func(id string) raft.StateMachine {
					logs[id] = &appliedLog{}
					return logs[id]
				},
			})
			c.net.SetDuplicateRate(1)
			w := &writer{c: c}
			leader := c.electLeader()
			w.write(leader.ID, 2)

			behind := otherIDs(c.ids, leader.ID)[0]
			held := c.nodes[behind].Status().LastLogIndex
			c.net.Partition([]string{behind}, otherIDs(c.ids, behind))
			w.writeUntilCompacted(leader.ID, []string{leader.ID}, held+1)

			c.net.Heal()
			c.fireUntil(200, behind+" caught up past what it had", func() bool {
				return c.nodes[behind].BaseIndex() > held
			})
			current := c.electLeader()
			w.write(current.ID, testThreshold)
			checkSameState(c, logs, current)
		})
	}
}
