package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
)

// Single-node tests of the leader side of log replication (§5.3, §5.4.2):
// how replies move nextIndex, matchIndex and commitIndex, and how a
// running leader proposes, replicates and repairs logs. The multi-node
// tests over transport.Network are in replication_cluster_test.go.

// newPassiveNode returns a node that is never started, with the given ID
// and peers, set to term and holding entries with logTerms and nil
// commands. Tests use it as a follower that a leader's RPCs reach
// directly.
func newPassiveNode(t *testing.T, id string, peers []string, term int, logTerms ...int) *Node {
	t.Helper()
	cfg := validConfig()
	cfg.ID, cfg.Peers = id, peers
	cfg.Logger = slog.New(slog.DiscardHandler)
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.setTermAndVote(term, ""); err != nil {
		t.Fatal(err)
	}
	for _, term := range logTerms {
		seedLog(t, n, LogEntry{Term: term})
	}
	return n
}

// deliverTo returns a scriptedTransport that hands every RPC to the node
// registered under the peer's ID, deep-copying Entries as Transport
// requires, so a leader built with newTimedNode talks to real receivers.
func deliverTo(followers map[string]*Node) *scriptedTransport {
	return &scriptedTransport{
		vote: func(_ context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
			return followers[peer].HandleRequestVote(args), nil
		},
		appendEntries: func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
			entries := make([]LogEntry, len(args.Entries))
			for i, e := range args.Entries {
				entries[i] = LogEntry{Term: e.Term, Command: bytes.Clone(e.Command)}
			}
			args.Entries = entries
			return followers[peer].HandleAppendEntries(args), nil
		},
	}
}

// startLeaderWithLog starts n1 over tr with the given peers and log, in
// term-1, and fires its election timeout so it wins term. tr must grant
// the votes.
func startLeaderWithLog(t *testing.T, peers []string, tr *scriptedTransport, term, commitIndex int, logTerms ...int) (*Node, *fakeclock.Clock) {
	t.Helper()
	n, clock := newTimedNode(t, peers, tr, &MemoryPersister{})
	n.mu.Lock()
	if err := n.setTermAndVote(term-1, ""); err != nil {
		t.Fatal(err)
	}
	for _, lt := range logTerms {
		seedLog(t, n, LogEntry{Term: lt, Command: []byte(fmt.Sprintf("L%d", len(n.log)))})
	}
	n.commitIndex = commitIndex
	n.mu.Unlock()
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader || s.Term != term {
		t.Fatalf("Status = %+v, want leader of term %d", s, term)
	}
	return n, clock
}

// leaderState is what handleAppendEntriesReply reads and changes.
type leaderState struct {
	next, match map[string]int
	commitIndex int
}

// leaderStateForTest returns copies of n's nextIndex and matchIndex and its
// commitIndex, read under n.mu.
func (n *Node) leaderStateForTest() leaderState {
	n.mu.Lock()
	defer n.mu.Unlock()
	return leaderState{next: maps.Clone(n.nextIndex), match: maps.Clone(n.matchIndex), commitIndex: n.commitIndex}
}

// otherThan returns ids without id.
func otherThan(ids []string, id string) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(x string) bool { return x == id })
}

// TestHandleAppendEntriesReply covers each way a reply moves the leader's
// nextIndex, matchIndex and commitIndex, on a leader n1 of a 5-node
// cluster that is not running, so a step back does not send a retry.
// Every peer other than n2 starts with nextIndex past the leader's last
// entry and matchIndex 0 unless the case says otherwise.
func TestHandleAppendEntriesReply(t *testing.T) {
	tests := []struct {
		name        string
		term        int
		logTerms    []int
		commitIndex int
		// n2 is the peer that replies; others sets matchIndex of the rest.
		n2Next, n2Match int
		others          map[string]int
		args            AppendEntriesArgs
		reply           AppendEntriesReply
		err             error

		wantNext, wantMatch, wantCommit int
		wantRole                        Role
		wantTerm                        int
	}{
		{
			name: "success raises matchIndex and nextIndex past the entries sent",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 3, n2Match: 2,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: own(3, 3)},
			reply:    AppendEntriesReply{Term: 3, Success: true},
			wantNext: 5, wantMatch: 4, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			name: "empty success matches up to PrevLogIndex",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 0,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3},
			reply:    AppendEntriesReply{Term: 3, Success: true},
			wantNext: 5, wantMatch: 4, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			name: "success completing a majority commits an entry of the current term",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 3, n2Match: 2, others: map[string]int{"n3": 4},
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: own(3, 3)},
			reply:    AppendEntriesReply{Term: 3, Success: true},
			wantNext: 5, wantMatch: 4, wantCommit: 4, wantRole: Leader, wantTerm: 3,
		},
		{
			name: "commit stops at the highest index a majority holds",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 3, n2Match: 2, others: map[string]int{"n3": 3},
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: own(3, 3)},
			reply:    AppendEntriesReply{Term: 3, Success: true},
			wantNext: 5, wantMatch: 4, wantCommit: 3, wantRole: Leader, wantTerm: 3,
		},
		{
			// Figure 8 (c): the term 2 entry at index 2 is on n1, n2 and n3,
			// a majority, but a leader of term 4 must not commit it by
			// counting replicas; a later leader could still overwrite it.
			name: "Figure 8: an earlier-term entry on a majority is not committed",
			term: 4, logTerms: []int{1, 2}, commitIndex: 1, n2Next: 2, n2Match: 1, others: map[string]int{"n3": 2},
			args:     AppendEntriesArgs{Term: 4, PrevLogIndex: 1, PrevLogTerm: 1, Entries: own(2)},
			reply:    AppendEntriesReply{Term: 4, Success: true},
			wantNext: 3, wantMatch: 2, wantCommit: 1, wantRole: Leader, wantTerm: 4,
		},
		{
			// Figure 8 (e): once an entry of term 4 is on a majority, it and
			// every entry before it are committed.
			name: "Figure 8: a current-term entry on a majority commits the earlier ones too",
			term: 4, logTerms: []int{1, 2, 4}, commitIndex: 1, n2Next: 3, n2Match: 2, others: map[string]int{"n3": 3},
			args:     AppendEntriesArgs{Term: 4, PrevLogIndex: 2, PrevLogTerm: 2, Entries: own(4)},
			reply:    AppendEntriesReply{Term: 4, Success: true},
			wantNext: 4, wantMatch: 3, wantCommit: 3, wantRole: Leader, wantTerm: 4,
		},
		{
			name: "a late success covering less does not lower matchIndex or nextIndex",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 4,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1, Entries: own(1)},
			reply:    AppendEntriesReply{Term: 3, Success: true},
			wantNext: 5, wantMatch: 4, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			name: "failure at nextIndex steps back by one",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 0,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3},
			reply:    AppendEntriesReply{Term: 3},
			wantNext: 4, wantMatch: 0, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			name: "failure for a request sent at an older nextIndex is ignored",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 3, n2Match: 0,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3},
			reply:    AppendEntriesReply{Term: 3},
			wantNext: 3, wantMatch: 0, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			// Only a follower refusing to delete a committed entry (D011)
			// rejects at or below its matchIndex.
			name: "failure never steps back to matchIndex",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 3, n2Match: 2,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: own(3, 3)},
			reply:    AppendEntriesReply{Term: 3},
			wantNext: 3, wantMatch: 2, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			// A follower that could not save the leader's term answers with
			// its old term (HandleAppendEntries); the reply says nothing
			// about its log.
			name: "reply with a lower term is ignored",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 0,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3},
			reply:    AppendEntriesReply{Term: 2},
			wantNext: 5, wantMatch: 0, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			name: "success for a request of an earlier leadership is ignored",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 0,
			args:     AppendEntriesArgs{Term: 1, PrevLogIndex: 0, Entries: own(1, 1)},
			reply:    AppendEntriesReply{Term: 1, Success: true},
			wantNext: 5, wantMatch: 0, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			// The follower had already moved to term 3 when the term 1
			// request arrived, so it answered with term 3. PrevLogIndex+1
			// happens to equal nextIndex, but the failure is about term 1.
			name: "failure for a request of an earlier leadership is ignored",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 0,
			args:     AppendEntriesArgs{Term: 1, PrevLogIndex: 4, PrevLogTerm: 1},
			reply:    AppendEntriesReply{Term: 3},
			wantNext: 5, wantMatch: 0, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
		{
			name: "a higher term deposes the leader",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 0,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3},
			reply:    AppendEntriesReply{Term: 5},
			wantRole: Follower, wantTerm: 5,
		},
		{
			name: "a failed RPC changes nothing",
			term: 3, logTerms: []int{1, 1, 3, 3}, n2Next: 5, n2Match: 0,
			args:     AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3},
			err:      errors.New("unreachable"),
			wantNext: 5, wantMatch: 0, wantCommit: 0, wantRole: Leader, wantTerm: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, _ := newNodeWithState(t, nodeState{term: tt.term, role: Leader, logTerms: tt.logTerms, commitIndex: tt.commitIndex})
			n.mu.Lock()
			last := n.lastLogIndex()
			for _, p := range n.peers {
				n.nextIndex[p], n.matchIndex[p] = last+1, tt.others[p]
			}
			n.nextIndex["n2"], n.matchIndex["n2"] = tt.n2Next, tt.n2Match
			n.mu.Unlock()

			tt.args.LeaderID = "n1"
			n.handleAppendEntriesReply("n2", tt.args, tt.reply, tt.err)

			s := n.Status()
			if s.Role != tt.wantRole || s.Term != tt.wantTerm {
				t.Fatalf("role %v term %d, want %v term %d", s.Role, s.Term, tt.wantRole, tt.wantTerm)
			}
			got := n.leaderStateForTest()
			if tt.wantRole != Leader {
				if got.next != nil || got.match != nil {
					t.Errorf("deposed leader kept nextIndex %v, matchIndex %v", got.next, got.match)
				}
				return
			}
			if got.next["n2"] != tt.wantNext || got.match["n2"] != tt.wantMatch || got.commitIndex != tt.wantCommit {
				t.Errorf("nextIndex[n2] %d, matchIndex[n2] %d, commitIndex %d; want %d, %d, %d",
					got.next["n2"], got.match["n2"], got.commitIndex, tt.wantNext, tt.wantMatch, tt.wantCommit)
			}
		})
	}
}

func TestProposeOnlyOnRunningLeader(t *testing.T) {
	t.Run("follower", func(t *testing.T) {
		n, _ := newTimedNode(t, []string{"n2", "n3"}, &scriptedTransport{vote: grantAll}, &MemoryPersister{})
		if _, _, ok := n.Propose([]byte("x")); ok {
			t.Error("a follower accepted a proposal")
		}
		if s := n.Status(); s.LastLogIndex != 0 {
			t.Errorf("LastLogIndex = %d, want 0", s.LastLogIndex)
		}
	})
	t.Run("candidate", func(t *testing.T) {
		n, clock := newTimedNode(t, []string{"n2", "n3"}, &scriptedTransport{vote: denyAll}, &MemoryPersister{})
		fire(t, n, clock)
		if s := n.Status(); s.Role != Candidate {
			t.Fatalf("Status = %+v, want candidate", s)
		}
		if _, _, ok := n.Propose([]byte("x")); ok {
			t.Error("a candidate accepted a proposal")
		}
	})
	t.Run("stopped leader", func(t *testing.T) {
		n, tr, _, _ := newLeader(t, acceptAll)
		n.Stop()
		sent := len(tr.appendEntriesSent())
		if _, _, ok := n.Propose([]byte("x")); ok {
			t.Error("a stopped leader accepted a proposal")
		}
		if s := n.Status(); s.LastLogIndex != 1 {
			t.Errorf("LastLogIndex = %d, want 1 (only the no-op)", s.LastLogIndex)
		}
		if got := len(tr.appendEntriesSent()); got != sent {
			t.Errorf("a stopped leader sent %d AppendEntries", got-sent)
		}
	})
}

// TestProposeReplicatesAndCommits proposes on a leader whose peers are
// real receivers. The entry goes out at once, a majority stores it, and
// the leader commits it; the followers learn the new commitIndex from the
// next heartbeat (receiver rule 5).
func TestProposeReplicatesAndCommits(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	followers := map[string]*Node{
		"n2": newPassiveNode(t, "n2", otherThan(ids, "n2"), 0),
		"n3": newPassiveNode(t, "n3", otherThan(ids, "n3"), 0),
	}
	tr := deliverTo(followers)
	n, clock := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 1, 0)

	// Index 1 is the no-op of term 1, already on a majority and committed
	// by the time the leader returns from winning.
	index, term, ok := n.Propose([]byte("set x"))
	if !ok || index != 2 || term != 1 {
		t.Fatalf("Propose = (%d, %d, %v), want (2, 1, true)", index, term, ok)
	}
	n.WaitForRPCs()

	if s := n.Status(); s.CommitIndex != 2 {
		t.Errorf("leader CommitIndex = %d, want 2", s.CommitIndex)
	}
	got := n.leaderStateForTest()
	for _, p := range []string{"n2", "n3"} {
		if got.match[p] != 2 || got.next[p] != 3 {
			t.Errorf("%s: matchIndex %d, nextIndex %d, want 2, 3", p, got.match[p], got.next[p])
		}
		f := followers[p]
		if l := f.Log(); len(l) != 2 || l[0].Term != 1 || len(l[0].Command) != 0 || l[1].Term != 1 || string(l[1].Command) != "set x" {
			t.Errorf("%s log = %s, want the no-op and the proposed entry", p, formatLog(l))
		}
		if s := f.Status(); s.CommitIndex != 1 {
			t.Errorf("%s CommitIndex = %d before the next heartbeat, want 1 (the no-op, which the proposal's request carried)", p, s.CommitIndex)
		}
	}

	fire(t, n, clock) // the next heartbeat carries LeaderCommit 2
	for _, p := range []string{"n2", "n3"} {
		if s := followers[p].Status(); s.CommitIndex != 2 {
			t.Errorf("%s CommitIndex = %d after a heartbeat, want 2", p, s.CommitIndex)
		}
	}
}

func TestProposeCopiesCommand(t *testing.T) {
	n, _, _, _ := newLeader(t, acceptAll)
	cmd := []byte("set x")
	if _, _, ok := n.Propose(cmd); !ok {
		t.Fatal("Propose refused on the leader")
	}
	copy(cmd, "XXXXX")
	n.WaitForRPCs()
	if got := string(n.Log()[1].Command); got != "set x" { // [0] is the no-op
		t.Errorf("log entry command = %q after the caller reused its buffer, want %q", got, "set x")
	}
}

func TestSingleNodeProposeCommitsAtOnce(t *testing.T) {
	n, clock := newTimedNode(t, nil, &scriptedTransport{vote: grantAll}, &MemoryPersister{})
	fire(t, n, clock)
	// The no-op at index 1 was committed on winning, with no peer to ask.
	if s := n.Status(); s.CommitIndex != 1 || s.LastLogIndex != 1 {
		t.Fatalf("after winning: Status = %+v, want CommitIndex and LastLogIndex 1", s)
	}
	for i := 1; i <= 3; i++ {
		index, _, ok := n.Propose([]byte{byte(i)})
		if !ok || index != i+1 {
			t.Fatalf("Propose #%d = (%d, _, %v), want (%d, _, true)", i, index, ok, i+1)
		}
		if s := n.Status(); s.CommitIndex != i+1 {
			t.Errorf("after Propose #%d: CommitIndex = %d, want %d (the node alone is a majority)", i, s.CommitIndex, i+1)
		}
	}
}

// TestLeaderRepairsFollowerLogs is Figure 7 in small. The new leader of
// term 6 has [1 1 1 4 4 5] and appends its no-op, so [1 1 1 4 4 5 6]. n2
// diverged under earlier leaders, with [1 1 1 2 2 3 3 3]; n3 is behind,
// with [1 1 1 4]. The leader starts with nextIndex 7 for both, the no-op's
// index, and steps back one entry per rejection, retrying at once, until
// each follower accepts; after one round both logs equal the leader's. The
// no-op is the first entry of term 6, so once a majority holds it the
// leader commits it and, through it, everything before it (§5.4.2, §8).
func TestLeaderRepairsFollowerLogs(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	followers := map[string]*Node{
		"n2": newPassiveNode(t, "n2", otherThan(ids, "n2"), 3, 1, 1, 1, 2, 2, 3, 3, 3),
		"n3": newPassiveNode(t, "n3", otherThan(ids, "n3"), 4, 1, 1, 1, 4),
	}
	tr := deliverTo(followers)
	// Record the PrevLogIndex of every request, per peer.
	var mu sync.Mutex
	prevs := map[string][]int{}
	deliver := tr.appendEntries
	tr.appendEntries = func(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		mu.Lock()
		prevs[peer] = append(prevs[peer], args.PrevLogIndex)
		mu.Unlock()
		return deliver(ctx, peer, args)
	}
	n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 6, 3, 1, 1, 1, 4, 4, 5)

	// n2 shares only the first three entries; n3 has the first four.
	mu.Lock()
	if want := []int{6, 5, 4, 3}; !slices.Equal(prevs["n2"], want) {
		t.Errorf("PrevLogIndex sent to n2 = %v, want %v", prevs["n2"], want)
	}
	if want := []int{6, 5, 4}; !slices.Equal(prevs["n3"], want) {
		t.Errorf("PrevLogIndex sent to n3 = %v, want %v", prevs["n3"], want)
	}
	mu.Unlock()

	want := []int{1, 1, 1, 4, 4, 5, 6}
	for _, p := range []string{"n2", "n3"} {
		if got := logTerms(followers[p]); !slices.Equal(got, want) {
			t.Errorf("%s log terms = %v, want the leader's %v", p, got, want)
		}
	}
	got := n.leaderStateForTest()
	for _, p := range []string{"n2", "n3"} {
		if got.match[p] != 7 || got.next[p] != 8 {
			t.Errorf("%s: matchIndex %d, nextIndex %d, want 7, 8", p, got.match[p], got.next[p])
		}
	}
	if got.commitIndex != 7 {
		t.Errorf("commitIndex = %d, want 7: the no-op of term 6 is on a majority and commits the earlier-term entries below it", got.commitIndex)
	}

	if _, _, ok := n.Propose([]byte("x")); !ok {
		t.Fatal("Propose refused on the leader")
	}
	n.WaitForRPCs()
	if s := n.Status(); s.CommitIndex != 8 {
		t.Errorf("CommitIndex = %d after a term 6 entry reached a majority, want 8", s.CommitIndex)
	}
}

// TestBackOffStopsAtFirstEntry: a peer that rejects every request, as a
// follower refusing to delete a committed entry does (D011), makes the
// leader step back to nextIndex 1 and then stop, instead of retrying
// forever.
func TestBackOffStopsAtFirstEntry(t *testing.T) {
	var mu sync.Mutex
	var prevs []int
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if peer == "n2" {
			mu.Lock()
			prevs = append(prevs, args.PrevLogIndex)
			mu.Unlock()
			return AppendEntriesReply{Term: args.Term}, nil
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}}
	n, clock := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 3, 0, 1, 1, 2)

	mu.Lock()
	if want := []int{3, 2, 1, 0}; !slices.Equal(prevs, want) {
		t.Errorf("PrevLogIndex sent to n2 = %v, want %v", prevs, want)
	}
	mu.Unlock()
	if got := n.leaderStateForTest().next["n2"]; got != 1 {
		t.Errorf("nextIndex[n2] = %d, want 1", got)
	}

	// The next heartbeat probes at index 1 once more, and nothing else.
	fire(t, n, clock)
	mu.Lock()
	defer mu.Unlock()
	if want := []int{3, 2, 1, 0, 0}; !slices.Equal(prevs, want) {
		t.Errorf("PrevLogIndex sent to n2 after one more heartbeat = %v, want %v", prevs, want)
	}
}

// TestLateReplyFromEarlierLeadershipIsIgnored: n1 leads term 1 and
// replicates one entry, steps down when the leader of term 2 contacts it,
// then wins term 3. Replies to term 1's requests that arrive only now must
// leave term 3's nextIndex and matchIndex alone, even when they look like
// they answer the current nextIndex. The replies are handed to
// handleAppendEntriesReply directly, as if their RPCs had been delayed
// across both elections, because a transport that held an RPC that long
// would keep WaitForRPCs from returning.
func TestLateReplyFromEarlierLeadershipIsIgnored(t *testing.T) {
	reachable := true
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if !reachable {
			return AppendEntriesReply{}, errors.New("unreachable")
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	fire(t, n, clock) // leader of term 1
	if _, _, ok := n.Propose([]byte("x")); !ok {
		t.Fatal("Propose refused on the leader")
	}
	n.WaitForRPCs()
	// The no-op is at index 1 and the proposal at index 2; the last request
	// carries just the proposal, after the no-op.
	term1Request := tr.appendEntriesSent()[len(tr.appendEntriesSent())-1]
	if term1Request.Term != 1 || len(term1Request.Entries) != 1 || term1Request.PrevLogIndex != 1 {
		t.Fatalf("last request = %+v, want term 1 carrying the entry at index 2", term1Request)
	}

	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 2, LeaderID: "n2", PrevLogIndex: 2, PrevLogTerm: 1}); !r.Success {
		t.Fatalf("term 2 heartbeat rejected: %+v", r)
	}
	reachable = false // read by the RPCs of the next election, after WaitForRPCs
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader || s.Term != 3 {
		t.Fatalf("Status = %+v, want leader of term 3", s)
	}
	before := n.leaderStateForTest()
	if before.next["n2"] != 3 || before.match["n2"] != 0 {
		t.Fatalf("term 3 starts with nextIndex %d, matchIndex %d for n2, want 3, 0", before.next["n2"], before.match["n2"])
	}

	late := []struct {
		args  AppendEntriesArgs
		reply AppendEntriesReply
	}{
		// The success term 1's request would have got.
		{term1Request, AppendEntriesReply{Term: 1, Success: true}},
		// n2 had already moved to term 3 when a term 1 heartbeat at
		// PrevLogIndex 2 reached it; nextIndex is 3 now, so without the
		// term check this would step it back.
		{AppendEntriesArgs{Term: 1, LeaderID: "n1", PrevLogIndex: 2, PrevLogTerm: 1}, AppendEntriesReply{Term: 3}},
	}
	for _, l := range late {
		n.handleAppendEntriesReply("n2", l.args, l.reply, nil)
		if got := n.leaderStateForTest(); got.next["n2"] != 3 || got.match["n2"] != 0 || got.commitIndex != before.commitIndex {
			t.Errorf("after a late reply %+v to %+v: nextIndex %d, matchIndex %d, commitIndex %d; want unchanged",
				l.reply, l.args, got.next["n2"], got.match["n2"], got.commitIndex)
		}
	}
}

// TestEntriesSentAreCappedSlices: the Entries a leader sends are a slice
// of its own log with no spare capacity, so even a transport that
// appended to them (which Transport forbids) would write to a new array,
// never into the leader's log.
func TestEntriesSentAreCappedSlices(t *testing.T) {
	var mu sync.Mutex
	var caps, lens []int
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		mu.Lock()
		caps, lens = append(caps, cap(args.Entries)), append(lens, len(args.Entries))
		mu.Unlock()
		return AppendEntriesReply{}, errors.New("unreachable") // keep nextIndex where it is
	}}
	n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 2, 0, 1)
	for range 3 {
		n.Propose([]byte("x"))
		// One request per peer is outstanding at a time (D043): wait for each
		// failure so that the next proposal sends again.
		n.WaitForRPCs()
	}
	mu.Lock()
	defer mu.Unlock()
	for i := range caps {
		if caps[i] != lens[i] {
			t.Errorf("request %d: Entries has len %d but cap %d", i, lens[i], caps[i])
		}
	}
	// The unreachable peers keep nextIndex at 2, the index of the no-op that
	// follows the seeded entry, so the last request carries the no-op and
	// all 3 proposals.
	if slices.Max(lens) != 4 {
		t.Errorf("longest Entries = %d, want the no-op and the 3 proposed entries", slices.Max(lens))
	}
}

// TestStoppedLeaderDoesNotRetry: after Stop a leader keeps its role (for
// inspection) but has no leaderCtx, and Stop no longer waits for new RPC
// goroutines. A failure reply that arrives after Stop, as the in-memory
// transport can deliver (it does not re-check ctx once the receiver has
// answered), may step nextIndex back but must not send a retry.
func TestStoppedLeaderDoesNotRetry(t *testing.T) {
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(ctx context.Context, _ string, _ AppendEntriesArgs) (AppendEntriesReply, error) {
		if err := ctx.Err(); err != nil {
			return AppendEntriesReply{}, err
		}
		return AppendEntriesReply{}, errors.New("unreachable") // keep nextIndex where it is
	}}
	n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 2, 0, 1) // nextIndex[n2] = 2
	n.Stop()
	sent := len(tr.appendEntriesSent())

	n.handleAppendEntriesReply("n2", AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: 1, PrevLogTerm: 1}, AppendEntriesReply{Term: 2}, nil)
	n.WaitForRPCs()
	if got := len(tr.appendEntriesSent()); got != sent {
		t.Errorf("a stopped leader sent %d AppendEntries after a late failure reply, want 0", got-sent)
	}
	if got := n.leaderStateForTest().next["n2"]; got != 1 {
		t.Errorf("nextIndex[n2] = %d, want 1 (the step back itself is harmless)", got)
	}
}
