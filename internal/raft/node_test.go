package raft

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

// Test doubles. They do nothing yet: NewNode must not touch its
// dependencies, and later milestones replace these with real fakes.

type nopTransport struct{}

func (nopTransport) RequestVote(context.Context, string, RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

func (nopTransport) AppendEntries(context.Context, string, AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, nil
}

type nopStateMachine struct{}

func (nopStateMachine) Apply(int, []byte) {}

// Compile-time checks that the doubles and SystemClock satisfy the
// interfaces.
var (
	_ Transport    = nopTransport{}
	_ StateMachine = nopStateMachine{}
	_ Clock        = SystemClock{}
)

func newTestNode(t *testing.T, id string, peers []string) *Node {
	t.Helper()
	n, err := NewNode(id, peers, nopTransport{}, nopStateMachine{}, SystemClock{})
	if err != nil {
		t.Fatalf("NewNode(%q, %v): %v", id, peers, err)
	}
	return n
}

func TestNewNodeDefaults(t *testing.T) {
	n := newTestNode(t, "n1", []string{"n2", "n3"})

	want := Status{
		ID:           "n1",
		Role:         Follower,
		Term:         0,
		VotedFor:     "",
		CommitIndex:  0,
		LastApplied:  0,
		LastLogIndex: 0,
		LastLogTerm:  0,
	}
	if got := n.Status(); got != want {
		t.Errorf("Status() = %+v, want %+v", got, want)
	}

	// Internal state not visible through Status.
	if len(n.log) != 1 || n.log[0].Term != 0 || n.log[0].Command != nil {
		t.Errorf("log = %+v, want only the term-0 sentinel", n.log)
	}
	if n.nextIndex != nil || n.matchIndex != nil {
		t.Errorf("leader state should be nil on a follower: nextIndex=%v matchIndex=%v", n.nextIndex, n.matchIndex)
	}
	if got := n.peers; len(got) != 2 || got[0] != "n2" || got[1] != "n3" {
		t.Errorf("peers = %v, want [n2 n3]", got)
	}
}

func TestNewNodeSingleNodeCluster(t *testing.T) {
	for _, peers := range [][]string{nil, {}} {
		n := newTestNode(t, "solo", peers)
		if len(n.peers) != 0 {
			t.Errorf("peers = %v, want empty", n.peers)
		}
		if got := n.Status().Role; got != Follower {
			t.Errorf("Role = %v, want follower", got)
		}
	}
}

func TestNewNodeCopiesPeers(t *testing.T) {
	peers := []string{"n2", "n3"}
	n := newTestNode(t, "n1", peers)
	peers[0] = "mutated"
	if n.peers[0] != "n2" {
		t.Errorf("node shares the caller's peers slice: peers[0] = %q", n.peers[0])
	}
}

// nodeConfig bundles NewNode's arguments so table-driven tests can start
// from a valid config and break one field at a time.
type nodeConfig struct {
	id        string
	peers     []string
	transport Transport
	sm        StateMachine
	clock     Clock
}

func validConfig() nodeConfig {
	return nodeConfig{
		id:        "n1",
		peers:     []string{"n2", "n3"},
		transport: nopTransport{},
		sm:        nopStateMachine{},
		clock:     SystemClock{},
	}
}

func TestNewNodeValidatesConfig(t *testing.T) {
	tests := []struct {
		name string
		// invalidate breaks one field of a valid config; nil keeps it valid.
		invalidate func(*nodeConfig)
		// wantErr is a substring of the expected error; "" means success.
		wantErr string
	}{
		{"valid", nil, ""},
		{"valid single node", func(c *nodeConfig) { c.peers = nil }, ""},
		{"empty id", func(c *nodeConfig) { c.id = "" }, "node id must not be empty"},
		{"empty peer id", func(c *nodeConfig) { c.peers = []string{"n2", ""} }, "peer id must not be empty"},
		{"self in peers", func(c *nodeConfig) { c.peers = []string{"n2", "n1"} }, "must not include the node itself"},
		{"duplicate peer", func(c *nodeConfig) { c.peers = []string{"n2", "n3", "n2"} }, "duplicate peer"},
		{"nil transport", func(c *nodeConfig) { c.transport = nil }, "transport must not be nil"},
		{"nil state machine", func(c *nodeConfig) { c.sm = nil }, "state machine must not be nil"},
		{"nil clock", func(c *nodeConfig) { c.clock = nil }, "clock must not be nil"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := validConfig()
			if tt.invalidate != nil {
				tt.invalidate(&c)
			}
			n, err := NewNode(c.id, c.peers, c.transport, c.sm, c.clock)
			if tt.wantErr == "" {
				if err != nil || n == nil {
					t.Fatalf("NewNode = (%v, %v), want a node and no error", n, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("NewNode error = %v, want one containing %q", err, tt.wantErr)
			}
			if n != nil {
				t.Errorf("NewNode returned a node alongside error %v", err)
			}
		})
	}
}

// TestStatusReflectsState sets every field Status reports to a distinct
// non-zero value, so a field that is mis-mapped or hardcoded fails.
func TestStatusReflectsState(t *testing.T) {
	n := newTestNode(t, "n1", []string{"n2", "n3"})
	n.mu.Lock()
	n.role = Leader
	n.currentTerm = 7
	n.votedFor = "n2"
	n.log = append(n.log, LogEntry{Term: 2}, LogEntry{Term: 4}, LogEntry{Term: 5}, LogEntry{Term: 5})
	n.commitIndex = 3
	n.lastApplied = 2
	n.mu.Unlock()

	want := Status{
		ID:           "n1",
		Role:         Leader,
		Term:         7,
		VotedFor:     "n2",
		CommitIndex:  3,
		LastApplied:  2,
		LastLogIndex: 4,
		LastLogTerm:  5,
	}
	if got := n.Status(); got != want {
		t.Errorf("Status() = %+v, want %+v", got, want)
	}
}

func TestLastLogIndexAndTerm(t *testing.T) {
	tests := []struct {
		name      string
		entries   []LogEntry // appended after the sentinel
		wantIndex int
		wantTerm  int
	}{
		{name: "empty log", entries: nil, wantIndex: 0, wantTerm: 0},
		{name: "one entry", entries: []LogEntry{{Term: 1}}, wantIndex: 1, wantTerm: 1},
		{
			name:      "multiple terms",
			entries:   []LogEntry{{Term: 1}, {Term: 1}, {Term: 3}},
			wantIndex: 3,
			wantTerm:  3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t, "n1", []string{"n2", "n3"})
			n.mu.Lock()
			n.log = append(n.log, tt.entries...)
			n.mu.Unlock()

			s := n.Status()
			if s.LastLogIndex != tt.wantIndex || s.LastLogTerm != tt.wantTerm {
				t.Errorf("(LastLogIndex, LastLogTerm) = (%d, %d), want (%d, %d)",
					s.LastLogIndex, s.LastLogTerm, tt.wantIndex, tt.wantTerm)
			}
		})
	}
}

// TestStatusConcurrent checks that Status takes the lock: run with -race,
// concurrent readers and a writer must not race.
func TestStatusConcurrent(t *testing.T) {
	n := newTestNode(t, "n1", []string{"n2", "n3"})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = n.Status()
			}
		}()
	}
	for j := 0; j < 100; j++ {
		n.mu.Lock()
		n.currentTerm++
		n.log = append(n.log, LogEntry{Term: n.currentTerm})
		n.mu.Unlock()
	}
	wg.Wait()

	if s := n.Status(); s.Term != 100 || s.LastLogIndex != 100 || s.LastLogTerm != 100 {
		t.Errorf("Status() = %+v, want term, last log index and term all 100", s)
	}
}

func TestRoleString(t *testing.T) {
	tests := []struct {
		role Role
		want string
	}{
		{Follower, "follower"},
		{Candidate, "candidate"},
		{Leader, "leader"},
		{Role(7), "Role(7)"},
	}
	for _, tt := range tests {
		if got := tt.role.String(); got != tt.want {
			t.Errorf("Role(%d).String() = %q, want %q", int(tt.role), got, tt.want)
		}
	}
}

func TestRoleZeroValueIsFollower(t *testing.T) {
	var r Role
	if r != Follower {
		t.Errorf("zero Role = %v, want follower (§5.2: servers start as followers)", r)
	}
}

func TestSystemClock(t *testing.T) {
	var c SystemClock
	before := time.Now()
	if now := c.Now(); now.Before(before) {
		t.Errorf("Now() = %v, earlier than %v", now, before)
	}
	select {
	case <-c.After(time.Millisecond):
	case <-time.After(5 * time.Second):
		t.Fatal("After(1ms) did not fire within 5s")
	}
}
