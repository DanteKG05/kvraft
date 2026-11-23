package raft_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/transport"
)

// Multi-node log replication tests (§5.3, §5.4), on the cluster harness in
// election_cluster_test.go. settle checks Election Safety and State
// Machine Safety after every step, so every test here also checks that no
// committed entry is ever replaced.

// propose proposes cmd on node id, which must be the running leader, and
// waits for the RPCs it caused. It returns the entry's index.
func (c *cluster) propose(id, cmd string) int {
	c.t.Helper()
	index, _, ok := c.nodes[id].Propose([]byte(cmd))
	if !ok {
		c.t.Fatalf("%s refused to propose %q: Status = %+v", id, cmd, c.nodes[id].Status())
	}
	c.settle()
	return index
}

// fireUntil fires timers until done reports true, failing the test after
// limit timers.
func (c *cluster) fireUntil(limit int, what string, done func() bool) {
	c.t.Helper()
	for i := 0; !done(); i++ {
		if i == limit {
			c.t.Fatalf("not %s after %d timers", what, limit)
		}
		c.fireNext()
	}
}

// leaderAmong returns the status of a node in ids that is leader of a term
// above minTerm, or false.
func (c *cluster) leaderAmong(ids []string, minTerm int) (raft.Status, bool) {
	for _, id := range ids {
		if s := c.nodes[id].Status(); s.Role == raft.Leader && s.Term > minTerm {
			return s, true
		}
	}
	return raft.Status{}, false
}

// converge waits for the cluster to agree on one log: a single leader
// whose last entry is from its own term (it proposes "final" if not, so
// the entries before it can commit, §5.4.2), and every node holding that
// log with all of it committed. It returns the leader's log.
func (c *cluster) converge() []raft.LogEntry {
	c.t.Helper()
	var final []raft.LogEntry
	c.fireUntil(100, "converged", func() bool {
		var leader raft.Status
		for _, l := range c.leaders() {
			if l.Term > leader.Term {
				leader = l
			}
		}
		if leader.ID == "" {
			return false
		}
		if leader.LastLogTerm != leader.Term {
			c.propose(leader.ID, "final")
		}
		final = c.nodes[leader.ID].Log()
		for _, id := range c.ids {
			s := c.nodes[id].Status()
			if s.CommitIndex != len(final) || !sameLog(c.nodes[id].Log(), final) {
				return false
			}
		}
		return true
	})
	return final
}

// sameLog reports whether a and b hold the same entries.
func sameLog(a, b []raft.LogEntry) bool {
	return slices.EqualFunc(a, b, func(x, y raft.LogEntry) bool {
		return x.Term == y.Term && string(x.Command) == string(y.Command)
	})
}

// commands returns the commands of log, as strings.
func commands(log []raft.LogEntry) []string {
	out := make([]string, len(log))
	for i, e := range log {
		out[i] = string(e.Command)
	}
	return out
}

// TestClusterReplicatesEntries covers the first acceptance criterion of
// #7: entries proposed on the leader reach every follower in order, the
// leader commits them once a majority has them, and the followers commit
// them on the next heartbeat.
func TestClusterReplicatesEntries(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := range uint64(5) {
			t.Run(fmt.Sprintf("%d nodes, seed %d", size, seed), func(t *testing.T) {
				c := newCluster(t, size, seed)
				l := c.electLeader()
				var want []string
				for i := 1; i <= 5; i++ {
					cmd := fmt.Sprintf("cmd%d", i)
					if index := c.propose(l.ID, cmd); index != i {
						t.Fatalf("Propose(%q) got index %d, want %d", cmd, index, i)
					}
					want = append(want, cmd)
				}
				if s := c.nodes[l.ID].Status(); s.CommitIndex != 5 {
					t.Fatalf("leader CommitIndex = %d, want 5", s.CommitIndex)
				}
				for _, id := range otherIDs(c.ids, l.ID) {
					if _, _, ok := c.nodes[id].Propose([]byte("x")); ok {
						t.Errorf("follower %s accepted a proposal", id)
					}
				}

				c.fireNext() // the leader's next heartbeat carries LeaderCommit 5
				for _, id := range c.ids {
					s := c.nodes[id].Status()
					log := c.nodes[id].Log()
					if got := commands(log); !slices.Equal(got, want) {
						t.Errorf("%s log = %v, want %v", id, got, want)
					}
					for _, e := range log {
						if e.Term != l.Term {
							t.Errorf("%s holds an entry of term %d, want %d", id, e.Term, l.Term)
						}
					}
					if s.CommitIndex != 5 {
						t.Errorf("%s CommitIndex = %d, want 5", id, s.CommitIndex)
					}
				}
			})
		}
	}
}

// TestClusterLaggingFollowerCatchesUp covers the second acceptance
// criterion of #7. A follower is cut off while the leader commits three
// entries with the rest. When the partition heals, the follower's higher
// term (it kept starting elections, and there is no Pre-Vote) deposes the
// leader; the follower cannot win with its empty log, and whoever does
// starts with nextIndex past its own last entry for every peer, so it
// steps back to index 1 for the lagging follower before it can send it
// the entries.
func TestClusterLaggingFollowerCatchesUp(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := range uint64(5) {
			t.Run(fmt.Sprintf("%d nodes, seed %d", size, seed), func(t *testing.T) {
				c := newCluster(t, size, seed)
				l := c.electLeader()
				lagging := otherIDs(c.ids, l.ID)[0]
				c.net.Partition([]string{lagging}, otherIDs(c.ids, lagging))
				for i := 1; i <= 3; i++ {
					c.propose(l.ID, fmt.Sprintf("cmd%d", i))
				}
				if s := c.nodes[l.ID].Status(); s.CommitIndex != 3 {
					t.Fatalf("leader CommitIndex = %d without %s, want 3 (a majority is left)", s.CommitIndex, lagging)
				}
				for range 10 {
					c.fireNext()
				}
				if s := c.nodes[lagging].Status(); s.LastLogIndex != 0 || s.Term <= l.Term {
					t.Fatalf("cut-off %s: Status = %+v, want an empty log and a term above %d", lagging, s, l.Term)
				}

				c.net.Heal()
				final := c.converge()
				if got := commands(final)[:3]; !slices.Equal(got, []string{"cmd1", "cmd2", "cmd3"}) {
					t.Errorf("final log starts %v, want the three committed commands", got)
				}
			})
		}
	}
}

// figure8 sets up the situation of Figure 8 (c) in a 5-node cluster:
//
//	(a) s1 leads; cut off with s2 alone, it proposes "a", which reaches s2
//	    only.
//	(b) The other three elect s5, which is cut off from everyone before it
//	    proposes "b", so "b" is on s5 alone.
//	(c) Everyone but s5 can talk again. Only s1 or s2 can win the next
//	    election (the other two have empty logs), and the winner, w,
//	    brings the other two up to date: "a" is now on four of the five
//	    nodes, but it is from an earlier term than w's.
//
// The names follow the paper's servers, though which node plays which part
// depends on the seed. It returns s1's term, s5's ID and w.
func figure8(t *testing.T, c *cluster) (aTerm int, s5 string, w raft.Status) {
	t.Helper()
	s1 := c.electLeader()
	s2 := otherIDs(c.ids, s1.ID)[0]
	rest := otherIDs(c.ids, s1.ID, s2)
	c.net.Partition([]string{s1.ID, s2}, rest)
	c.propose(s1.ID, "a")

	var leader5 raft.Status
	c.fireUntil(50, "a leader among "+fmt.Sprint(rest), func() bool {
		var ok bool
		leader5, ok = c.leaderAmong(rest, s1.Term)
		return ok
	})
	s5 = leader5.ID
	c.net.Partition([]string{s5}, c.ids)
	c.propose(s5, "b")

	c.net.Heal()
	mid := otherIDs(c.ids, s5)
	c.net.Partition([]string{s5}, mid)
	c.fireUntil(50, "a leader of "+fmt.Sprint(mid)+" holding \"a\" everywhere", func() bool {
		var ok bool
		if w, ok = c.leaderAmong(mid, leader5.Term); !ok {
			return false
		}
		for _, id := range mid {
			if s := c.nodes[id].Status(); s.LastLogIndex != 1 || s.LastLogTerm != s1.Term {
				return false
			}
		}
		return true
	})
	if w.ID != s1.ID && w.ID != s2 {
		t.Fatalf("leader %s won with an empty log", w.ID)
	}
	return s1.Term, s5, w
}

// TestClusterFigure8 covers the third acceptance criterion of #7: an entry
// from an earlier term is not committed by counting replicas (§5.4.2,
// Figure 8). After figure8, "a" is on four of the five nodes, yet w does
// not commit it; then s5 rejoins while w is cut off, which is Figure 8
// (d). If s5 wins (its last entry has the highest term, so it can), it
// replaces "a" with "b" everywhere, which would break State Machine
// Safety had "a" been committed. Whether s5 or one of the others wins
// depends on the seed and, for some seeds, on the order in which
// concurrent RPCs are scheduled; settle checks safety either way. Several
// seeds reproduce the overwrite on every run, and when all seeds run the
// test requires at least one of them to.
func TestClusterFigure8(t *testing.T) {
	const seeds = 10
	ran, overwritten := 0, 0
	for seed := range uint64(seeds) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			ran++
			c := newCluster(t, 5, seed)
			_, _, w := figure8(t, c)

			for range 10 {
				c.fireNext()
			}
			for _, id := range c.ids {
				if s := c.nodes[id].Status(); s.CommitIndex != 0 {
					t.Fatalf("%s: CommitIndex = %d, want 0: \"a\" is on a majority but from an earlier term", id, s.CommitIndex)
				}
			}

			// (d): w is lost and s5 rejoins.
			c.net.Heal()
			c.net.Partition([]string{w.ID}, otherIDs(c.ids, w.ID))
			c.fireUntil(50, "a new leader without "+w.ID, func() bool {
				_, ok := c.leaderAmong(otherIDs(c.ids, w.ID), w.Term)
				return ok
			})
			c.net.Heal()
			switch got := commands(c.converge())[0]; got {
			case "b":
				overwritten++ // s5 won and replaced "a" everywhere
			case "a":
			default:
				t.Errorf("index 1 holds %q, want \"a\" or \"b\"", got)
			}
		})
	}
	// Only when every seed ran, so that running one seed alone with -run
	// does not fail here.
	if ran == seeds && overwritten == 0 {
		t.Error("no seed reproduced Figure 8 (d): s5 never won; change the seeds")
	}
}

// TestClusterFigure8CommitThroughCurrentTerm is Figure 8 (e): after
// figure8, w proposes "c" in its own term. Once "c" is on a majority, w
// commits it and, with it, "a" before it (Log Matching, §5.3). s5 can now
// never win, and when it rejoins its conflicting "b" is replaced.
func TestClusterFigure8CommitThroughCurrentTerm(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 5, seed)
			aTerm, s5, w := figure8(t, c)

			if index := c.propose(w.ID, "c"); index != 2 {
				t.Fatalf("\"c\" got index %d, want 2", index)
			}
			if s := c.nodes[w.ID].Status(); s.CommitIndex != 2 {
				t.Fatalf("w CommitIndex = %d, want 2: \"c\" is on a majority and from w's term", s.CommitIndex)
			}
			if got := c.committed[1]; got.Term != aTerm || string(got.Command) != "a" {
				t.Errorf("committed index 1 = %+v, want \"a\" of term %d", got, aTerm)
			}

			c.net.Heal()
			final := c.converge()
			if got := commands(final)[:2]; !slices.Equal(got, []string{"a", "c"}) {
				t.Errorf("final log starts %v, want [a c]", got)
			}
			if got := commands(c.nodes[s5].Log()); slices.Contains(got, "b") {
				t.Errorf("s5 (%s) still holds \"b\": %v", s5, got)
			}
		})
	}
}

// TestClusterDeposedLeaderEntriesInFlight runs, end to end and with real
// delays, the interleaving #30 asked for: a leader cut off from the
// majority proposes entries nobody else gets, while the majority elects a
// new leader that commits entries of its own. After the heal, one Advance
// fires both leaders' heartbeat timers, so the deposed leader's requests,
// whose Entries are slices of its log, are sent concurrently with the new
// leader's requests that truncate that log.
//
// The in-memory transport copies Entries before it delays a request
// (D006), so the old slices are only read in the short window before that
// copy, and the race detector catches a truncation that overwrote them in
// place only some of the time. TestAppendEntriesTruncationKeepsOldSlices
// is the deterministic guard for that; this test checks that the cluster
// converges on the new leader's entries. The capped slices matter most
// for a network transport (#14) that encodes a request as it sends it.
func TestClusterDeposedLeaderEntriesInFlight(t *testing.T) {
	for seed := range uint64(5) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)
			c.net.SetMaxDelay(2 * time.Millisecond)
			old := c.electLeader()
			rest := otherIDs(c.ids, old.ID)
			c.net.Partition([]string{old.ID}, rest)
			for i := 1; i <= 3; i++ {
				c.propose(old.ID, fmt.Sprintf("old%d", i))
			}
			var replacement raft.Status
			c.fireUntil(50, "a leader among "+fmt.Sprint(rest), func() bool {
				var ok bool
				replacement, ok = c.leaderAmong(rest, old.Term)
				return ok
			})
			for i := 1; i <= 2; i++ {
				c.propose(replacement.ID, fmt.Sprintf("new%d", i))
			}

			c.net.Heal()
			c.clock.Advance(3 * 50 * time.Millisecond) // several heartbeat intervals at once
			c.settle()
			final := c.converge()
			if got := commands(final)[:2]; !slices.Equal(got, []string{"new1", "new2"}) {
				t.Errorf("final log starts %v, want the committed [new1 new2]", got)
			}
			for _, cmd := range commands(final) {
				if cmd == "old1" || cmd == "old2" || cmd == "old3" {
					t.Errorf("final log %v holds the deposed leader's uncommitted %q", commands(final), cmd)
				}
			}
		})
	}
}

// TestClusterReplicationWithMessageLoss proposes on whichever node leads
// while 20% of requests and replies are lost, so elections fail, requests
// arrive with gaps and replies are missing. Which RPC is lost depends on
// scheduling (D006), so the test asserts only what holds on every
// interleaving: settle's safety checks after every step, and that once the
// loss stops the cluster converges on one log that keeps every entry
// committed along the way.
func TestClusterReplicationWithMessageLoss(t *testing.T) {
	for seed := range uint64(3) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 5, seed)
			c.net.SetDropRate(0.2)
			for i := range 100 {
				c.fireNext()
				for _, l := range c.leaders() {
					if _, _, ok := c.nodes[l.ID].Propose([]byte(fmt.Sprintf("cmd%d", i))); ok {
						c.settle()
					}
				}
			}
			committedBefore := len(c.committed)
			if committedBefore == 0 {
				t.Error("nothing was committed in 100 timers with 20% loss")
			}
			c.net.SetDropRate(0)
			final := c.converge()
			if len(final) < committedBefore {
				t.Errorf("final log has %d entries, fewer than the %d committed before", len(final), committedBefore)
			}
		})
	}
}

// TestClusterReplicationOnSystemClock proposes on a 3-node cluster running
// on the real clock, so the race detector sees replication racing with
// real timers, elections and Stop. Like TestClusterOnSystemClock it polls
// rather than steps, and it asserts only that the committed prefixes of
// all nodes agree and that something proposed gets committed everywhere.
func TestClusterReplicationOnSystemClock(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	nodes := startNodes(t, transport.NewNetwork(1), ids, nodeOptions{electionTimeout: 5 * time.Millisecond})

	deadline := time.Now().Add(10 * time.Second)
	for proposed := 0; proposed < 20; {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of 20 proposals accepted within 10s", proposed)
		}
		for _, n := range nodes {
			if _, _, ok := n.Propose([]byte(fmt.Sprintf("cmd%d", proposed))); ok {
				proposed++
			}
		}
		time.Sleep(time.Millisecond)
	}

	for {
		if time.Now().After(deadline) {
			t.Fatal("the nodes did not all commit an entry within 10s")
		}
		var logs [][]raft.LogEntry
		minCommit := -1
		for _, id := range ids {
			// Status before Log: the log never loses an entry at or below
			// commitIndex, so log[:CommitIndex] is the committed prefix.
			s := nodes[id].Status()
			log := nodes[id].Log()
			logs = append(logs, log[:s.CommitIndex])
			if minCommit == -1 || s.CommitIndex < minCommit {
				minCommit = s.CommitIndex
			}
		}
		for i := range logs {
			n := min(len(logs[i]), len(logs[0]))
			if !sameLog(logs[i][:n], logs[0][:n]) {
				t.Fatalf("committed prefixes disagree: %v and %v", commands(logs[0]), commands(logs[i]))
			}
		}
		if minCommit > 0 {
			return
		}
		// A leader commits entries of earlier terms only through one of
		// its own (§5.4.2), so keep proposing in case leadership moved.
		for _, n := range nodes {
			n.Propose([]byte("tick"))
		}
		time.Sleep(time.Millisecond)
	}
}
