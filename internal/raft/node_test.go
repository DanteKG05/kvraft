package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
)

// Test doubles. They do nothing yet: NewNode must not touch its
// dependencies, and later milestones replace these with real fakes.

type nopTransport struct{}

func (nopTransport) RequestVote(context.Context, string, RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

func (nopTransport) PreVote(context.Context, string, PreVoteArgs) (PreVoteReply, error) {
	return PreVoteReply{}, nil
}

func (nopTransport) AppendEntries(context.Context, string, AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, nil
}

func (nopTransport) InstallSnapshot(context.Context, string, InstallSnapshotArgs) (InstallSnapshotReply, error) {
	return InstallSnapshotReply{}, nil
}

type nopStateMachine struct{}

func (nopStateMachine) Apply(int, []byte)    {}
func (nopStateMachine) Snapshot() []byte     { return nil }
func (nopStateMachine) Restore([]byte) error { return nil }

// Compile-time checks that the doubles and SystemClock satisfy the
// interfaces.
var (
	_ Transport    = nopTransport{}
	_ StateMachine = nopStateMachine{}
	_ Clock        = SystemClock{}
	_ Clock        = (*fakeclock.Clock)(nil)
)

// epoch is the start time of every fake clock in this package's tests.
var epoch = time.Unix(1_000_000, 0)

// validConfig returns a Config that NewNode accepts, with the required
// fields set plus a fresh fake clock and a seeded Rand, so that no test
// depends on the wall clock or on random timeouts by accident. Tests
// change one field at a time from here; the tests of the defaults clear
// Clock and Rand explicitly.
func validConfig() Config {
	return Config{
		ID:           "n1",
		Peers:        []string{"n2", "n3"},
		Transport:    nopTransport{},
		StateMachine: nopStateMachine{},
		Persister:    &MemoryPersister{},
		Clock:        fakeclock.New(epoch),
		Rand:         rand.New(rand.NewPCG(1, 2)),
	}
}

// seedLog appends entries to n's log the way a node that had stored them
// would hold them: in n.log and in its Persister, so the two stay equal
// (Node.log). Tests that put entries in a node directly must use it, since
// the Persister rejects a write that leaves a gap after what it holds. The
// caller must hold n.mu.
func seedLog(t *testing.T, n *Node, entries ...LogEntry) {
	t.Helper()
	if err := n.persister.AppendEntries(n.lastLogIndex()+1, entries); err != nil {
		t.Fatal(err)
	}
	n.log = append(n.log, entries...)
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
		{"valid with only required fields", func(c *Config) { c.Clock, c.Rand = nil, nil }, ""},
		{"valid with all optional fields", func(c *Config) {
			c.Logger = slog.New(slog.DiscardHandler)
			c.ElectionTimeout = time.Second
			c.HeartbeatInterval = 100 * time.Millisecond
		}, ""},
		{"heartbeat interval just below election timeout", func(c *Config) {
			c.ElectionTimeout, c.HeartbeatInterval = time.Second, time.Second-time.Nanosecond
		}, ""},
		{"valid single node", func(c *Config) { c.Peers = nil }, ""},
		{"empty id", func(c *Config) { c.ID = "" }, "Config.ID must not be empty"},
		{"empty peer id", func(c *Config) { c.Peers = []string{"n2", ""} }, "Config.Peers must not contain an empty ID"},
		{"self in peers", func(c *Config) { c.Peers = []string{"n2", "n1"} }, "Config.Peers must not include the node itself"},
		{"duplicate peer", func(c *Config) { c.Peers = []string{"n2", "n3", "n2"} }, `Config.Peers contains "n2" twice`},
		{"nil transport", func(c *Config) { c.Transport = nil }, "Config.Transport must not be nil"},
		{"nil state machine", func(c *Config) { c.StateMachine = nil }, "Config.StateMachine must not be nil"},
		{"nil persister", func(c *Config) { c.Persister = nil }, "Config.Persister must not be nil"},
		{"negative election timeout", func(c *Config) { c.ElectionTimeout = -time.Millisecond }, "Config.ElectionTimeout must not be negative"},
		{"negative heartbeat interval", func(c *Config) { c.HeartbeatInterval = -time.Millisecond }, "Config.HeartbeatInterval must not be negative"},
		{"heartbeat interval equal to election timeout", func(c *Config) {
			c.ElectionTimeout, c.HeartbeatInterval = time.Second, time.Second
		}, "must be positive and less than ElectionTimeout"},
		{"heartbeat interval above the default election timeout", func(c *Config) {
			c.HeartbeatInterval = DefaultElectionTimeout + time.Millisecond
		}, "must be positive and less than ElectionTimeout"},
		{"election timeout too short for a default heartbeat interval", func(c *Config) {
			c.ElectionTimeout = 2 * time.Nanosecond
		}, "must be positive and less than ElectionTimeout"},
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
		cfg := validConfig()
		cfg.Clock, cfg.Rand = nil, nil // the only test that wants SystemClock
		got := cfg.withDefaults()
		if _, ok := got.Clock.(SystemClock); !ok {
			t.Errorf("Clock = %T, want SystemClock", got.Clock)
		}
		if got.Logger != slog.Default() {
			t.Errorf("Logger = %p, want slog.Default() %p", got.Logger, slog.Default())
		}
		if got.ElectionTimeout != DefaultElectionTimeout {
			t.Errorf("ElectionTimeout = %v, want DefaultElectionTimeout (%v)", got.ElectionTimeout, DefaultElectionTimeout)
		}
		if got.HeartbeatInterval != 50*time.Millisecond {
			t.Errorf("HeartbeatInterval = %v, want 50ms (DefaultElectionTimeout / 3)", got.HeartbeatInterval)
		}
		if got.Rand == nil {
			t.Error("Rand = nil, want a randomly seeded generator")
		}
	})
	t.Run("set optional fields are kept", func(t *testing.T) {
		c, l, r := fakeclock.New(epoch), slog.New(slog.DiscardHandler), rand.New(rand.NewPCG(3, 4))
		cfg := validConfig()
		cfg.Clock, cfg.Logger, cfg.Rand, cfg.ElectionTimeout = c, l, r, time.Second
		got := cfg.withDefaults()
		if gotClock, ok := got.Clock.(*fakeclock.Clock); !ok || gotClock != c {
			t.Errorf("Clock = %#v, want the injected *fakeclock.Clock %p", got.Clock, c)
		}
		if got.Logger != l {
			t.Errorf("Logger = %p, want the injected logger %p", got.Logger, l)
		}
		if got.Rand != r {
			t.Errorf("Rand = %p, want the injected generator %p", got.Rand, r)
		}
		if got.ElectionTimeout != time.Second {
			t.Errorf("ElectionTimeout = %v, want 1s", got.ElectionTimeout)
		}
	})
	t.Run("heartbeat interval follows a set election timeout", func(t *testing.T) {
		cfg := validConfig()
		cfg.ElectionTimeout = 300 * time.Millisecond
		if got := cfg.withDefaults().HeartbeatInterval; got != 100*time.Millisecond {
			t.Errorf("HeartbeatInterval = %v, want 100ms (ElectionTimeout / 3)", got)
		}
	})
	t.Run("set heartbeat interval is kept", func(t *testing.T) {
		cfg := validConfig()
		cfg.HeartbeatInterval = 10 * time.Millisecond
		if got := cfg.withDefaults().HeartbeatInterval; got != 10*time.Millisecond {
			t.Errorf("HeartbeatInterval = %v, want the configured 10ms", got)
		}
	})
}

// TestNewNodeAppliesDefaults checks that NewNode goes through withDefaults
// rather than storing nil optional fields.
func TestNewNodeAppliesDefaults(t *testing.T) {
	cfg := validConfig()
	cfg.Clock, cfg.Rand = nil, nil
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := n.clock.(SystemClock); !ok {
		t.Errorf("clock = %T, want SystemClock", n.clock)
	}
	if n.logger == nil {
		t.Error("logger is nil, want slog.Default() with a node attribute")
	}
	if n.electionTimeout != DefaultElectionTimeout {
		t.Errorf("electionTimeout = %v, want %v", n.electionTimeout, DefaultElectionTimeout)
	}
	if n.heartbeatInterval != DefaultElectionTimeout/3 {
		t.Errorf("heartbeatInterval = %v, want %v", n.heartbeatInterval, DefaultElectionTimeout/3)
	}
	if n.rand == nil {
		t.Error("rand is nil, want a randomly seeded generator")
	}
}

func TestNewNodeKeepsInjectedClock(t *testing.T) {
	c := fakeclock.New(epoch)
	cfg := validConfig()
	cfg.Clock = c
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := n.clock.(*fakeclock.Clock); !ok || got != c {
		t.Errorf("clock = %#v, want the injected *fakeclock.Clock %p", n.clock, c)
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
	n.leaderID = "n3"
	seedLog(t, n, LogEntry{Term: 2}, LogEntry{Term: 4}, LogEntry{Term: 5}, LogEntry{Term: 5})
	n.commitIndex = 3
	n.lastApplied = 2
	n.mu.Unlock()

	want := Status{
		ID:           "n1",
		Role:         Leader,
		Term:         7,
		VotedFor:     "n2",
		LeaderID:     "n3",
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
			seedLog(t, n, tt.entries...)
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
		seedLog(t, n, LogEntry{Term: n.currentTerm})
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

func TestRoleText(t *testing.T) {
	for _, r := range []Role{Follower, Candidate, Leader} {
		text, err := r.MarshalText()
		if err != nil || string(text) != r.String() {
			t.Errorf("%v.MarshalText() = (%q, %v), want (%q, nil)", r, text, err, r.String())
		}
		var back Role
		if err := back.UnmarshalText(text); err != nil || back != r {
			t.Errorf("UnmarshalText(%q) = (%v, %v), want (%v, nil)", text, back, err, r)
		}
	}
	if _, err := Role(7).MarshalText(); err == nil {
		t.Error("Role(7).MarshalText() succeeded, want an error for an unknown role")
	}
	for _, bad := range []string{"", "Leader", "Role(7)", "2"} {
		r := Candidate
		if err := r.UnmarshalText([]byte(bad)); err == nil {
			t.Errorf("UnmarshalText(%q) succeeded with %v, want an error", bad, r)
		}
		if r != Candidate {
			t.Errorf("UnmarshalText(%q) changed the role to %v on error", bad, r)
		}
	}
}

// TestStatusJSON pins the JSON shape the HTTP status API serves: snake_case
// field names and the role by name.
func TestStatusJSON(t *testing.T) {
	s := Status{
		ID: "n2", Role: Leader, Term: 3, VotedFor: "n2", LeaderID: "n2",
		CommitIndex: 4, LastApplied: 2, LastLogIndex: 5, LastLogTerm: 3,
	}
	got, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"id":"n2","role":"leader","term":3,"voted_for":"n2","leader_id":"n2","commit_index":4,` +
		`"last_applied":2,"last_log_index":5,"last_log_term":3}`
	if string(got) != want {
		t.Errorf("json.Marshal(Status) =\n%s\nwant\n%s", got, want)
	}
	var back Status
	if err := json.Unmarshal(got, &back); err != nil || back != s {
		t.Errorf("round trip = (%+v, %v), want (%+v, nil)", back, err, s)
	}
	if _, err := json.Marshal(Status{Role: Role(7)}); err == nil {
		t.Error("encoding a Status with an unknown role succeeded, want an error")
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
	fired := make(chan struct{})
	c.AfterFunc(time.Millisecond, func() { close(fired) })
	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("AfterFunc(1ms) did not fire within 5s")
	}
	ran := false
	stop := c.AfterFunc(time.Hour, func() { ran = true })
	if !stop() || ran {
		t.Errorf("stop() of a pending AfterFunc = false or the callback ran")
	}
}
