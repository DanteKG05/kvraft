package store

import (
	"bytes"
	"errors"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// newTestStore returns a Store whose log output is captured in the
// returned buffer.
func newTestStore() (*Store, *bytes.Buffer) {
	var buf bytes.Buffer
	return NewWithLogger(slog.New(slog.NewTextHandler(&buf, nil))), &buf
}

// contents returns a copy of the store's map.
func contents(s *Store) map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.data)
}

func TestApply(t *testing.T) {
	type step struct {
		index   int
		command []byte
	}
	tests := []struct {
		name            string
		steps           []step
		want            map[string]string
		wantLastApplied int
		wantLog         []string // substrings the log must contain; nil means empty log
	}{
		{
			name:            "nothing applied",
			want:            map[string]string{},
			wantLastApplied: 0,
		},
		{
			name: "puts and deletes in order",
			steps: []step{
				{1, EncodePut("a", "1")},
				{2, EncodePut("b", "2")},
				{3, EncodePut("a", "3")},
				{4, EncodeDelete("b")},
				{5, EncodeDelete("missing")},
			},
			want:            map[string]string{"a": "3"},
			wantLastApplied: 5,
		},
		{
			name: "malformed command is skipped but its index counts",
			steps: []step{
				{1, EncodePut("a", "1")},
				{2, []byte{0x09, 'x'}},
				{3, EncodePut("b", "2")},
			},
			want:            map[string]string{"a": "1", "b": "2"},
			wantLastApplied: 3,
			wantLog:         []string{"skipping malformed command", "index=2", "component=store"},
		},
		{
			name: "malformed last command still becomes LastApplied",
			steps: []step{
				{1, EncodePut("a", "1")},
				{2, []byte{0x09, 'x'}},
			},
			want:            map[string]string{"a": "1"},
			wantLastApplied: 2,
			wantLog:         []string{"skipping malformed command", "index=2"},
		},
		{
			name: "empty command is a no-op whose index counts and is not logged",
			steps: []step{
				{1, nil},
				{2, EncodePut("a", "1")},
				{3, []byte{}},
				{4, EncodeDelete("a")},
				{5, nil},
			},
			want:            map[string]string{},
			wantLastApplied: 5,
		},
		{
			name: "a no-op at an index already applied is ignored like any other command",
			steps: []step{
				{1, EncodePut("a", "1")},
				{1, nil},
			},
			want:            map[string]string{"a": "1"},
			wantLastApplied: 1,
			wantLog:         []string{"apply out of order", "index=1", "last_applied=1"},
		},
		{
			name: "a gap before a no-op is still logged",
			steps: []step{
				{1, EncodePut("a", "1")},
				{3, nil},
			},
			want:            map[string]string{"a": "1"},
			wantLastApplied: 3,
			wantLog:         []string{"apply skipped committed entries", "index=3", "last_applied=1"},
		},
		{
			name: "repeated index is ignored",
			steps: []step{
				{1, EncodePut("a", "1")},
				{2, EncodeDelete("a")},
				{2, EncodePut("a", "again")},
			},
			want:            map[string]string{},
			wantLastApplied: 2,
			wantLog:         []string{"apply out of order", "index=2", "last_applied=2"},
		},
		{
			name: "lower index is ignored",
			steps: []step{
				{3, EncodePut("a", "1")},
				{1, EncodePut("a", "old")},
			},
			want:            map[string]string{"a": "1"},
			wantLastApplied: 3,
			wantLog:         []string{"apply out of order", "index=1", "last_applied=3"},
		},
		{
			name: "lower index after a malformed one is ignored",
			steps: []step{
				{1, []byte{0x09, 'x'}},
				{1, EncodePut("a", "1")},
			},
			want:            map[string]string{},
			wantLastApplied: 1,
			wantLog:         []string{"skipping malformed command", "apply out of order", "last_applied=1"},
		},
		{
			name:            "sentinel index 0 is never applied",
			steps:           []step{{0, EncodePut("a", "1")}},
			want:            map[string]string{},
			wantLastApplied: 0,
			wantLog:         []string{"apply out of order", "index=0"},
		},
		{
			name: "gap in indices is logged and the command still applied",
			steps: []step{
				{1, EncodePut("a", "1")},
				{3, EncodePut("b", "2")},
			},
			want:            map[string]string{"a": "1", "b": "2"},
			wantLastApplied: 3,
			wantLog:         []string{"apply skipped committed entries", "index=3", "last_applied=1"},
		},
		{
			name:            "first index above 1 is a gap",
			steps:           []step{{2, EncodePut("a", "1")}},
			want:            map[string]string{"a": "1"},
			wantLastApplied: 2,
			wantLog:         []string{"apply skipped committed entries", "index=2", "last_applied=0"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, logs := newTestStore()
			for _, st := range tt.steps {
				s.Apply(st.index, st.command)
			}
			if got := contents(s); !maps.Equal(got, tt.want) {
				t.Errorf("contents = %v, want %v", got, tt.want)
			}
			if got := s.LastApplied(); got != tt.wantLastApplied {
				t.Errorf("LastApplied = %d, want %d", got, tt.wantLastApplied)
			}
			if tt.wantLog == nil && logs.Len() != 0 {
				t.Errorf("unexpected log output:\n%s", logs)
			}
			for _, sub := range tt.wantLog {
				if !strings.Contains(logs.String(), sub) {
					t.Errorf("log output does not contain %q:\n%s", sub, logs)
				}
			}
		})
	}
}

// TestApplyDeterministic applies the same sequence, including malformed
// and out-of-order entries, to two stores and checks they end up
// identical, as two replicas must.
func TestApplyDeterministic(t *testing.T) {
	cmds := [][]byte{
		EncodePut("a", "1"),
		EncodePut("b", "2"),
		{0xff},
		EncodeDelete("a"),
		EncodePut("c", "3"),
		EncodePut("b", "4"),
	}
	var replicas [2]*Store
	for i := range replicas {
		replicas[i] = NewWithLogger(slog.New(slog.DiscardHandler))
		for j, c := range cmds {
			replicas[i].Apply(j+1, c)
		}
		replicas[i].Apply(2, EncodePut("late", "x")) // ignored on both
	}
	a, b := contents(replicas[0]), contents(replicas[1])
	if !maps.Equal(a, b) {
		t.Fatalf("replicas diverged: %v vs %v", a, b)
	}
	if want := map[string]string{"b": "4", "c": "3"}; !maps.Equal(a, want) {
		t.Fatalf("contents = %v, want %v", a, want)
	}
	if replicas[0].LastApplied() != len(cmds) || replicas[1].LastApplied() != len(cmds) {
		t.Fatalf("LastApplied = %d, %d, want %d", replicas[0].LastApplied(), replicas[1].LastApplied(), len(cmds))
	}
}

// TestApplyDoesNotRetainCommand checks that overwriting a command's bytes
// after Apply returns does not change the store.
func TestApplyDoesNotRetainCommand(t *testing.T) {
	s, _ := newTestStore()
	cmd := EncodePut("key", "value")
	s.Apply(1, cmd)
	for i := range cmd {
		cmd[i] = 'z'
	}
	if v, err := s.Get("key"); err != nil || v != "value" {
		t.Fatalf("Get(key) = %q, %v after overwriting the command; want value, nil", v, err)
	}
}

// TestApplyConcurrentWithReads runs Apply alongside Get and LastApplied, as
// the apply loop (#8) and HTTP readers will, under the race detector. The
// command at index i sets k to i, so a reader that has seen LastApplied
// reach some index must from then on see k at that value or later: the map
// and lastApplied change together, under one lock.
func TestApplyConcurrentWithReads(t *testing.T) {
	s := NewWithLogger(slog.New(slog.DiscardHandler))
	const n = 200
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= n; i++ {
			s.Apply(i, EncodePut("k", strconv.Itoa(i)))
		}
	}()
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			seen := 0 // highest LastApplied this reader has observed
			for seen < n {
				la := s.LastApplied()
				if la < seen {
					t.Errorf("LastApplied went from %d to %d", seen, la)
					return
				}
				seen = la
				v, err := s.Get("k")
				if errors.Is(err, ErrNotFound) {
					if seen > 0 {
						t.Errorf("k not found after LastApplied reached %d", seen)
						return
					}
					continue
				}
				got, err := strconv.Atoi(v)
				if err != nil {
					t.Errorf("Get(k) = %q: %v", v, err)
					return
				}
				if got < seen {
					t.Errorf("Get(k) = %d after LastApplied reached %d", got, seen)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestNewWithNilLogger(t *testing.T) {
	if s := NewWithLogger(nil); s.logger == nil {
		t.Fatal("NewWithLogger(nil) left the logger nil")
	}
}
