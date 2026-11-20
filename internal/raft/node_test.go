package raft

import (
	"bytes"
	"context"
	"log/slog"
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

// stubClock is a Clock distinct from SystemClock, so tests can tell
// whether NewNode kept an injected clock or substituted the default. It is
// only for identity checks: After never fires, so a timer wait on it would
// hang. Election tests (#4) need a real fake clock.
//
// It has a field so that two *stubClock values are distinct pointers: the
// Go spec allows pointers to different zero-size variables to compare
// equal, which would make the identity checks below meaningless.
type stubClock struct{ _ byte }

func (*stubClock) Now() time.Time                       { return time.Time{} }
func (*stubClock) After(time.Duration) <-chan time.Time { return nil }

// Compile-time checks that the doubles and SystemClock satisfy the
// interfaces.
var (
	_ Transport    = nopTransport{}
	_ StateMachine = nopStateMachine{}
	_ Clock        = SystemClock{}
	_ Clock        = (*stubClock)(nil)
)

// validConfig returns a Config that NewNode accepts, with only the
// required fields set. Tests change one field at a time from here.
func validConfig() Config {
	return Config{
		ID:           "n1",
		Peers:        []string{"n2", "n3"},
		Transport:    nopTransport{},
		StateMachine: nopStateMachine{},
		Persister:    &MemoryPersister{},
	}
}

func newTestNode(t *testing.T, id string, peers []string) *Node {
	t.Helper()
	cfg := validConfig()
	cfg.ID, cfg.Peers = id, peers
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatalf("NewNode(%+v): %v", cfg, err)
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

func TestNewNodeValidatesConfig(t *testing.T) {
	tests := []struct {
		name string
		// invalidate changes one field of a valid config; nil keeps it as is.
		invalidate func(*Config)
		// wantErr is a substring of the expected error; "" means success.
		wantErr string
	}{
		{"valid with only required fields", nil, ""},
		{"valid with all optional fields", func(c *Config) {
			c.Clock = &stubClock{}
			c.Logger = slog.New(slog.DiscardHandler)
		}, ""},
		{"valid single node", func(c *Config) { c.Peers = nil }, ""},
		{"empty id", func(c *Config) { c.ID = "" }, "Config.ID must not be empty"},
		{"empty peer id", func(c *Config) { c.Peers = []string{"n2", ""} }, "Config.Peers must not contain an empty ID"},
		{"self in peers", func(c *Config) { c.Peers = []string{"n2", "n1"} }, "Config.Peers must not include the node itself"},
		{"duplicate peer", func(c *Config) { c.Peers = []string{"n2", "n3", "n2"} }, `Config.Peers contains "n2" twice`},
		{"nil transport", func(c *Config) { c.Transport = nil }, "Config.Transport must not be nil"},
		{"nil state machine", func(c *Config) { c.StateMachine = nil }, "Config.StateMachine must not be nil"},
		{"nil persister", func(c *Config) { c.Persister = nil }, "Config.Persister must not be nil"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := validConfig()
			if tt.invalidate != nil {
				tt.invalidate(&c)
			}
			n, err := NewNode(c)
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

func TestConfigWithDefaults(t *testing.T) {
	t.Run("unset optional fields get defaults", func(t *testing.T) {
		got := validConfig().withDefaults()
		if _, ok := got.Clock.(SystemClock); !ok {
			t.Errorf("Clock = %T, want SystemClock", got.Clock)
		}
		if got.Logger != slog.Default() {
			t.Errorf("Logger = %p, want slog.Default() %p", got.Logger, slog.Default())
		}
	})
	t.Run("set optional fields are kept", func(t *testing.T) {
		c, l := &stubClock{}, slog.New(slog.DiscardHandler)
		cfg := validConfig()
		cfg.Clock, cfg.Logger = c, l
		got := cfg.withDefaults()
		if gotClock, ok := got.Clock.(*stubClock); !ok || gotClock != c {
			t.Errorf("Clock = %#v, want the injected *stubClock %p", got.Clock, c)
		}
		if got.Logger != l {
			t.Errorf("Logger = %p, want the injected logger %p", got.Logger, l)
		}
	})
}

// TestNewNodeAppliesDefaults checks that NewNode goes through withDefaults
// rather than storing nil optional fields.
func TestNewNodeAppliesDefaults(t *testing.T) {
	n := newTestNode(t, "n1", nil)
	if _, ok := n.clock.(SystemClock); !ok {
		t.Errorf("clock = %T, want SystemClock", n.clock)
	}
	if n.logger == nil {
		t.Error("logger is nil, want slog.Default() with a node attribute")
	}
}

func TestNewNodeKeepsInjectedClock(t *testing.T) {
	c := &stubClock{}
	cfg := validConfig()
	cfg.Clock = c
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := n.clock.(*stubClock); !ok || got != c {
		t.Errorf("clock = %#v, want the injected *stubClock %p", n.clock, c)
	}
}

// TestNewNodeLoggerHasNodeAttribute checks that every record the node logs
// is tagged with its ID. It injects a logger rather than swapping
// slog.Default, because slog.SetDefault also redirects the standard log
// package and restoring the previous default does not undo that.
func TestNewNodeLoggerHasNodeAttribute(t *testing.T) {
	var buf bytes.Buffer
	cfg := validConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&buf, nil))
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.logger.Info("hello")
	if got := buf.String(); !strings.Contains(got, `"node":"n1"`) || !strings.Contains(got, `"msg":"hello"`) {
		t.Errorf("log output = %q, want a hello record with node=n1", got)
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
		{name: "sentinel only", entries: nil, wantIndex: 0, wantTerm: 0},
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
