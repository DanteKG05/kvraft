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
// whose whole log is committed, and every running node (not a crashed one)
// holding that log. Its last entry is always from its own term, the no-op it
// appended on winning (D018), so the entries before it can commit (§5.4.2).
// It returns the leader's log.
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
		final = c.nodes[leader.ID].Log()
		for _, id := range c.running() {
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
				want := []string{""} // the leader's no-op (D018)
				for i := 1; i <= 5; i++ {
					cmd := fmt.Sprintf("cmd%d", i)
					if index := c.propose(l.ID, cmd); index != i+1 {
						t.Fatalf("Propose(%q) got index %d, want %d", cmd, index, i+1)
					}
					want = append(want, cmd)
				}
				if s := c.nodes[l.ID].Status(); s.CommitIndex != 6 {
					t.Fatalf("leader CommitIndex = %d, want 6", s.CommitIndex)
				}
				for _, id := range otherIDs(c.ids, l.ID) {
					if _, _, ok := c.nodes[id].Propose([]byte("x")); ok {
						t.Errorf("follower %s accepted a proposal", id)
					}
				}

				c.fireNext() // the leader's next heartbeat carries LeaderCommit 6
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
					if s.CommitIndex != 6 {
						t.Errorf("%s CommitIndex = %d, want 6", id, s.CommitIndex)
					}
				}
			})
		}
	}
}

// TestClusterLaggingFollowerCatchesUp covers the second acceptance
// criterion of #7. A follower is cut off while the leader commits three
// entries with the rest. It hears nothing, but its pre-vote rounds get no
// answer (D040), so it stays in the leader's term with only the no-op in its
// log. Then the partition heals, in one of two ways:
//
//   - The leader stays. It was never deposed, so its nextIndex for the
//     follower is where it left off, and the next heartbeat brings the
//     follower up to date.
//   - The leader crashes at that moment, before it has sent the follower
//     anything. The follower cannot win with a log that holds only the
//     no-op (D018), and whoever does starts with nextIndex past its own
//     last entry for every peer, so it steps back to index 2 for the lagging
//     follower before it can send it the entries.
func TestClusterLaggingFollowerCatchesUp(t *testing.T) {
	for _, size := range []int{3, 5} {
		for _, crashLeader := range []bool{false, true} {
			for seed := range uint64(5) {
				t.Run(fmt.Sprintf("%d nodes, leader crashes %v, seed %d", size, crashLeader, seed), func(t *testing.T) {
					c := newCluster(t, size, seed)
					l := c.electLeader()
					lagging := otherIDs(c.ids, l.ID)[0]
					c.net.Partition([]string{lagging}, otherIDs(c.ids, lagging))
					for i := 1; i <= 3; i++ {
						c.propose(l.ID, fmt.Sprintf("cmd%d", i))
					}
					if s := c.nodes[l.ID].Status(); s.CommitIndex != 4 {
						t.Fatalf("leader CommitIndex = %d without %s, want 4 (the no-op and 3 entries; a majority is left)", s.CommitIndex, lagging)
					}
					for range 10 {
						c.fireNext()
					}
					if s := c.nodes[lagging].Status(); s.LastLogIndex != 1 || s.Term != l.Term {
						t.Fatalf("cut-off %s: Status = %+v, want only the no-op in its log and the leader's term %d", lagging, s, l.Term)
					}

					c.net.Heal()
					if crashLeader {
						c.crash(l.ID)
					}
					final := c.converge()
					if got := commands(final)[:4]; !slices.Equal(got, []string{"", "cmd1", "cmd2", "cmd3"}) {
						t.Errorf("final log starts %v, want the no-op and the three committed commands", got)
					}
					leaders := c.leaders()
					switch {
					case len(leaders) != 1:
						t.Errorf("leaders = %+v, want one", leaders)
					case crashLeader && leaders[0].Term <= l.Term:
						t.Errorf("leader %+v after the old one crashed, want a higher term than %d", leaders[0], l.Term)
					case !crashLeader && (leaders[0].ID != l.ID || leaders[0].Term != l.Term):
						t.Errorf("leader %+v after the heal, want %s still leading term %d", leaders[0], l.ID, l.Term)
					}
				})
			}
		}
	}
}

// figure8 sets up the situation of Figure 8 (c) in a 5-node cluster:
//
//	(a) s1 leads; cut off with s2 alone, it proposes "a", which reaches s2
//	    only.
//	(b) The other three elect s5, which is cut off from everyone before it
//	    replicates anything of its own term, so its "b" is on s5 alone.
//	(c) Everyone but s5 can talk again. Only s1 or s2 can win the next
//	    election (the other two have shorter logs), and the winner, w,
//	    brings one more node, x, up to date: "a" is now on three of the
//	    five nodes, a majority, but it is from an earlier term than w's.
//
// The names follow the paper's servers, though which node plays which part
// depends on the seed.
//
// A leader appends a no-op of its own term when it wins (D018) and sends
// it in the same AppendEntries as the entries it repairs, so a leader can
// never learn that "a" is on a majority without learning the same of its
// no-op, which it then commits and "a" with it (D018 explains why that
// leaves the counting rule to a unit test). The cluster can still reach the
// state the paper's Figure 8 starts from, "a" on a majority, from an earlier
// term and uncommitted, but requests have to be lost to get there, as a
// crash loses them in the paper: in (b) every AppendEntries
// from the three nodes is lost, so s5 wins with nothing replicated, and in
// (c) every AppendEntries is lost except those to x, so w's no-op is on w
// and x only, two of five. The filter stays on when figure8 returns, so w
// cannot commit anything; the caller lifts it with c.setDrop(nil). w and x are
// stalled (c.stall) as well, since a leader that runs steps down when only one
// peer answers it.
//
// It returns s1's term, s5's ID and w.
func figure8(t *testing.T, c *cluster) (aTerm int, s5 string, w raft.Status) {
	t.Helper()
	s1 := c.electLeader() // its no-op is index 1, on every node
	s2 := otherIDs(c.ids, s1.ID)[0]
	rest := otherIDs(c.ids, s1.ID, s2)
	c.net.Partition([]string{s1.ID, s2}, rest)
	c.propose(s1.ID, "a") // index 2

	c.setDrop(func(_ string, args raft.AppendEntriesArgs) bool { return slices.Contains(rest, args.LeaderID) })
	var leader5 raft.Status
	c.fireUntil(50, "a leader among "+fmt.Sprint(rest), func() bool {
		var ok bool
		leader5, ok = c.leaderAmong(rest, s1.Term)
		return ok
	})
	s5 = leader5.ID
	c.net.Partition([]string{s5}, c.ids)
	c.propose(s5, "b") // index 3, after s5's own no-op at index 2

	c.net.Heal()
	mid := otherIDs(c.ids, s5)
	x := otherIDs(rest, s5)[0]
	c.net.Partition([]string{s5}, mid)
	c.setDrop(func(to string, _ raft.AppendEntriesArgs) bool { return to != x })
	c.fireUntil(50, "a leader of "+fmt.Sprint(mid)+" whose \"a\" and no-op reached "+x, func() bool {
		var ok bool
		if w, ok = c.leaderAmong(mid, leader5.Term); !ok {
			return false
		}
		s := c.nodes[x].Status()
		return s.LastLogIndex == 3 && s.LastLogTerm == w.Term
	})
	if w.ID != s1.ID && w.ID != s2 {
		t.Fatalf("leader %s won with a short log", w.ID)
	}
	// w hears from x only, which is not a majority, so a w that ran would
	// step down after an election timeout (D041) and the state of Figure 8
	// would be gone: stall it, and x with it, so that x, which stops hearing
	// w, does not start an election either. Both still handle every RPC.
	c.stall(w.ID)
	c.stall(x)
	if got := commands(c.nodes[x].Log()); !slices.Equal(got, []string{"", "a", ""}) {
		t.Fatalf("%s holds %v, want [\"\" a \"\"]: the test needs \"a\" on three nodes", x, got)
	}
	return s1.Term, s5, w
}

// TestClusterFigure8 covers the third acceptance criterion of #7: an entry
// from an earlier term is not committed by counting replicas (§5.4.2,
// Figure 8). After figure8, "a" is on three of the five nodes, yet w does
// not commit it (it cannot commit its own no-op either, which is on two
// nodes); then s5 rejoins while w is cut off, which is Figure 8 (d). If s5
// wins (its last entry has the highest term, so it can), it replaces "a"
// with its own no-op everywhere, which would break State Machine Safety
// had "a" been committed. Whether s5 or one of the others wins
// depends on the seed and, for some seeds, on the order in which
// concurrent RPCs are scheduled; settle checks safety either way. Several
// seeds reproduce the overwrite on every run, and when all seeds run the
// test requires at least one of them to.
//
// With the no-op (D018) this is a test of the overwrite path and of State
// Machine Safety (settle), and its CommitIndex check is a check of state,
// not of the rule: that a leader does not commit an earlier-term entry by
// counting replicas is pinned by the Figure 8 cases of
// TestHandleAppendEntriesReply.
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
			// Only the first leader's no-op, at index 1, is committed.
			for _, id := range c.ids {
				if s := c.nodes[id].Status(); s.CommitIndex > 1 {
					t.Fatalf("%s: CommitIndex = %d, want at most 1: \"a\" is on a majority but from an earlier term", id, s.CommitIndex)
				}
			}

			// (d): w is lost and s5 rejoins.
			c.setDrop(nil)
			c.net.Heal()
			c.net.Partition([]string{w.ID}, otherIDs(c.ids, w.ID))
			c.fireUntil(50, "a new leader without "+w.ID, func() bool {
				_, ok := c.leaderAmong(otherIDs(c.ids, w.ID), w.Term)
				return ok
			})
			c.net.Heal()
			final := commands(c.converge())
			switch got := final[1]; got {
			case "":
				// s5 won and replaced "a" with its own no-op, followed by "b".
				overwritten++
				if final[2] != "b" {
					t.Errorf("final log %q, want s5's no-op at index 2 followed by \"b\"", final)
				}
			case "a":
			default:
				t.Errorf("index 2 holds %q, want \"a\" or s5's no-op", got)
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
// figure8, the lost requests get through and w proposes "c" in its own
// term. Once "c" is on a majority, w commits it and, with it, "a" and w's
// no-op before it (Log Matching, §5.3). s5 can now never win, and when it
// rejoins its conflicting entries are replaced.
func TestClusterFigure8CommitThroughCurrentTerm(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 5, seed)
			aTerm, s5, w := figure8(t, c)

			c.setDrop(nil)
			if index := c.propose(w.ID, "c"); index != 4 {
				t.Fatalf("\"c\" got index %d, want 4", index)
			}
			if s := c.nodes[w.ID].Status(); s.CommitIndex != 4 {
				t.Fatalf("w CommitIndex = %d, want 4: \"c\" is on a majority and from w's term", s.CommitIndex)
			}
			if got := c.committed[2]; got.Term != aTerm || string(got.Command) != "a" {
				t.Errorf("committed index 2 = %+v, want \"a\" of term %d", got, aTerm)
			}

			c.net.Heal()
			final := c.converge()
			if got := commands(final)[:4]; !slices.Equal(got, []string{"", "a", "", "c"}) {
				t.Errorf("final log starts %v, want [\"\" a \"\" c]", got)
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
// new leader that commits entries of its own. The old leader is stalled, as a
// paused process would be, so that it has not stepped down for lack of
// replies (D041). A stalled leader sends no heartbeat, so after the heal the
// deposed leader's request comes from one more proposal, not from a timer
// as before: it is one request in the air instead of a round, and one Advance
// fires the new leader's heartbeat timer, so the request, whose Entries are
// slices of the deposed leader's log, is sent concurrently with the new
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
			// Stalled, the old leader does not notice that nobody answers it
			// (D041); a leader that ran would be a follower by the heal.
			c.stall(old.ID)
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
			// The stalled old leader sends no heartbeat, so one more proposal is
			// what puts its requests, with Entries sliced from its log, in the
			// air as the new leader's heartbeats arrive.
			if _, _, ok := c.nodes[old.ID].Propose([]byte("old4")); !ok {
				t.Fatalf("the old leader refused a proposal: Status = %+v", c.nodes[old.ID].Status())
			}
			c.clock.Advance(3 * 50 * time.Millisecond) // several heartbeat intervals at once
			c.settle()
			final := c.converge()
			// The old leader's no-op, the replacement's no-op, then its entries.
			if got := commands(final)[:4]; !slices.Equal(got, []string{"", "", "new1", "new2"}) {
				t.Errorf("final log starts %v, want the two no-ops and the committed [new1 new2]", got)
			}
			for _, cmd := range commands(final) {
				if cmd == "old1" || cmd == "old2" || cmd == "old3" || cmd == "old4" {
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
	nodes := startNodes(t, transport.NewNetwork(1), ids, nodeOptions{electionTimeout: 5 * time.Millisecond, openPersister: memoryStorage(t)})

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
