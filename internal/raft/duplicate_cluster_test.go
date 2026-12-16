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

// repeatCounter passes a node's RPCs through and counts the requests the node
// has been given before: AppendEntries with entries, and InstallSnapshot.
// Heartbeats are left out, since a leader sends identical ones without any
// help from the network. Nothing in these tests makes a leader resend the
// other two after they have arrived, so a repeat is the network's copy.
type repeatCounter struct {
	*raft.Node

	mu              sync.Mutex
	seen            map[string]bool
	appendRepeats   int
	snapshotRepeats int
}

// countRepeats registers a repeatCounter in front of every node of c.
func countRepeats(c *cluster) map[string]*repeatCounter {
	counters := make(map[string]*repeatCounter)
	for _, id := range c.ids {
		counters[id] = &repeatCounter{Node: c.nodes[id], seen: make(map[string]bool)}
		c.net.Register(id, counters[id])
	}
	return counters
}

// count adds one to n if the request key names has arrived before.
func (r *repeatCounter) count(key string, n *int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seen[key] {
		*n++
	}
	r.seen[key] = true
}

// repeats returns how many repeated AppendEntries and InstallSnapshot
// requests the counters have seen between them.
func repeats(counters map[string]*repeatCounter) (appends, snapshots int) {
	for _, r := range counters {
		r.mu.Lock()
		appends += r.appendRepeats
		snapshots += r.snapshotRepeats
		r.mu.Unlock()
	}
	return appends, snapshots
}

func (r *repeatCounter) HandleAppendEntries(args raft.AppendEntriesArgs) raft.AppendEntriesReply {
	if len(args.Entries) > 0 {
		r.count(fmt.Sprintf("append %v", args), &r.appendRepeats)
	}
	return r.Node.HandleAppendEntries(args)
}

func (r *repeatCounter) HandleInstallSnapshot(args raft.InstallSnapshotArgs) raft.InstallSnapshotReply {
	r.count(fmt.Sprintf("snapshot %v", args), &r.snapshotRepeats)
	return r.Node.HandleInstallSnapshot(args)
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
				counters := countRepeats(c)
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

				// The second change: cut the new leader off as well.
				others := otherIDs(c.ids, next.ID)
				c.net.Partition([]string{next.ID}, others)
				var last raft.Status
				c.fireUntil(100, "a leader among "+fmt.Sprint(others), func() bool {
					var ok bool
					last, ok = c.leaderAmong(others, next.Term)
					return ok
				})
				c.propose(last.ID, "e")
				c.propose(last.ID, "f")
				c.net.Heal()
				final := c.converge()

				got := slices.DeleteFunc(commands(final), func(cmd string) bool { return cmd == "" })
				if want := []string{"a", "b", "c", "d", "e", "f"}; !slices.Equal(got, want) {
					t.Errorf("final log holds commands %v, want %v", got, want)
				}
				var applied []appliedEntry
				for i, e := range final {
					applied = append(applied, appliedEntry{i + 1, string(e.Command)})
				}
				for _, id := range c.ids {
					if err := c.waitApplied(id, len(final), final[len(final)-1].Term); err != nil {
						t.Fatalf("%s: %v", id, err)
					}
					if got := logs[id].get(); !slices.Equal(got, applied) {
						t.Errorf("%s applied %v, want %v", id, got, applied)
					}
				}
				// At rate 0.5 which request is duplicated depends on the order
				// of the leader's parallel sends (D006), so only rate 1
				// guarantees that some entries arrived twice.
				if appends, _ := repeats(counters); rate == 1 && appends == 0 {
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
			counters := countRepeats(c)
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
			if _, snapshots := repeats(counters); snapshots == 0 {
				t.Error("no InstallSnapshot arrived twice; the test exercised no duplicated snapshot")
			}
		})
	}
}
