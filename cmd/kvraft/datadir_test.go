package main

import (
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

func TestOpenPersister(t *testing.T) {
	t.Run("no directory keeps the state in memory", func(t *testing.T) {
		p, err := openPersister("")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := p.(*raft.MemoryPersister); !ok {
			t.Errorf("openPersister(\"\") = %T, want *raft.MemoryPersister", p)
		}
	})

	t.Run("creates a missing directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "node1")
		p, err := openPersister(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := p.(*raft.FilePersister); !ok {
			t.Errorf("openPersister(%q) = %T, want *raft.FilePersister", dir, p)
		}
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			t.Fatalf("data directory not created: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o700 {
			t.Errorf("data directory mode = %o, want 700", perm)
		}
	})

	t.Run("keeps an existing directory and its contents", func(t *testing.T) {
		dir := t.TempDir()
		keep := filepath.Join(dir, "keep")
		if err := os.WriteFile(keep, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openPersister(dir); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(keep); err != nil {
			t.Errorf("existing file gone: %v", err)
		}
	})

	t.Run("a file in the way is an error", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openPersister(path); err == nil {
			t.Error("openPersister over a regular file succeeded, want an error")
		}
	})

	t.Run("the files are named after the state file", func(t *testing.T) {
		dir := t.TempDir()
		p, err := openPersister(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.SaveState(raft.PersistentState{CurrentTerm: 1, VotedFor: "n1"}); err != nil {
			t.Fatal(err)
		}
		if err := p.AppendEntries(1, []raft.LogEntry{{Term: 1, Command: []byte("c")}}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closePersister(p) })
		if err := p.SaveSnapshot(raft.Snapshot{LastIncludedIndex: 1, LastIncludedTerm: 1}); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		want := []string{stateFileName, stateFileName + ".log", stateFileName + ".snapshot"}
		if !slices.Equal(names, want) {
			t.Errorf("data directory holds %q, want %q", names, want)
		}
	})
}

// closePersister releases p's file, if it has one; a MemoryPersister has
// nothing to close.
func closePersister(p raft.Persister) {
	if c, ok := p.(io.Closer); ok {
		_ = c.Close()
	}
}

// diskNode is a one-node cluster over a data directory: the node, its store
// and an HTTP server, on a fake clock of its own.
type diskNode struct {
	clock *fakeclock.Clock
	node  *raft.Node
	url   string
}

// startOverDir builds a node the way main does over dataDir, as a process
// started for the first or the n-th time would, and starts it. The node,
// the server and the persister's file are closed when the test ends. A test
// can call node.Stop early to end the node, and the persister stays open
// until then on purpose, as a killed process would leave it; the next call
// opens the same files with a persister of its own.
func startOverDir(t *testing.T, dataDir string) *diskNode {
	t.Helper()
	return startOverDirWithSnapshots(t, dataDir, 0)
}

// startOverDirWithSnapshots is startOverDir with -snapshot-threshold set.
func startOverDirWithSnapshots(t *testing.T, dataDir string, threshold int) *diskNode {
	t.Helper()
	p, err := openPersister(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closePersister(p) })
	clock := fakeclock.New(time.Unix(1_000_000, 0))
	s := store.NewWithLogger(slog.New(slog.DiscardHandler))
	node, err := newSingleNode("n1", clock, s, p, threshold)
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	t.Cleanup(node.Stop)
	srv := httptest.NewServer(newHandler(s, node, nil))
	t.Cleanup(srv.Close)
	return &diskNode{clock: clock, node: node, url: srv.URL}
}

// elect fires the node's election timer and checks that it became leader.
func (d *diskNode) elect(t *testing.T) raft.Status {
	t.Helper()
	if !d.clock.AdvanceToNext() {
		t.Fatal("the node armed no election timer")
	}
	st := d.node.Status()
	if st.Role != raft.Leader {
		t.Fatalf("after its election timeout the node is %v, want Leader", st.Role)
	}
	return st
}

// TestRestartOverDataDirResumes writes through a node, builds a new node
// over the same directory as a restarted process would, and checks that it
// has the same term, vote and log, and that once elected it serves the old
// entries and takes new writes.
func TestRestartOverDataDirResumes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")

	first := startOverDir(t, dir)
	led := first.elect(t)
	for k, v := range map[string]string{"a": "1", "b": "2"} {
		if code, body := do(t, http.DefaultClient, "PUT", first.url+"/kv/"+k, v); code != http.StatusNoContent {
			t.Fatalf("PUT %s: status %d %q, want 204", k, code, body)
		}
	}
	before := first.node.Status()
	if before.LastLogIndex < 2 {
		t.Fatalf("log has %d entries after two writes, want at least 2", before.LastLogIndex)
	}
	first.node.Stop() // the process ends; the persister is closed at cleanup

	second := startOverDir(t, dir)
	st := second.node.Status()
	if st.Term != led.Term || st.VotedFor != led.VotedFor {
		t.Errorf("restarted node has term %d, vote %q; want term %d, vote %q", st.Term, st.VotedFor, led.Term, led.VotedFor)
	}
	if st.LastLogIndex != before.LastLogIndex || st.LastLogTerm != before.LastLogTerm {
		t.Errorf("restarted node's log ends at index %d term %d; want index %d term %d",
			st.LastLogIndex, st.LastLogTerm, before.LastLogIndex, before.LastLogTerm)
	}
	if st.Role == raft.Leader {
		t.Errorf("restarted node is %v before its election timeout, want a follower: leadership is not persisted", st.Role)
	}

	// A new leader commits entries of earlier terms only together with one of
	// its own (§5.4.2, D012), which its no-op is (D018). A read waits for its
	// barrier, so the first one already sees the replayed log (D021).
	if got := second.elect(t); got.Term <= led.Term {
		t.Errorf("re-elected in term %d, want a term above %d", got.Term, led.Term)
	}
	if code, body := do(t, http.DefaultClient, "GET", second.url+"/kv/a", ""); code != http.StatusOK || body != "1" {
		t.Errorf("GET a before any write after the restart = %d %q, want 200 \"1\"", code, body)
	}
	if code, body := do(t, http.DefaultClient, "PUT", second.url+"/kv/c", "3"); code != http.StatusNoContent {
		t.Fatalf("PUT c after the restart: status %d %q, want 204", code, body)
	}
	for k, want := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		if code, body := do(t, http.DefaultClient, "GET", second.url+"/kv/"+k, ""); code != http.StatusOK || body != want {
			t.Errorf("GET %s after the restart = %d %q, want 200 %q", k, code, body, want)
		}
	}
}

// TestCorruptDataDirRefusesToStart checks that a damaged state file stops
// the node from being built (the binary then exits) instead of running as if
// it had never voted, which D015 refuses for the same reason.
func TestCorruptDataDirRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, stateFileName), []byte("not a state record"), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := openPersister(dir)
	if err != nil {
		t.Fatalf("openPersister: %v (the damage is found when the node loads its state)", err)
	}
	t.Cleanup(func() { closePersister(p) })
	clock := fakeclock.New(time.Unix(1_000_000, 0))
	if node, err := newSingleNode("n1", clock, store.New(), p, 0); err == nil {
		node.Stop()
		t.Fatal("newSingleNode over a corrupt state file succeeded, want an error")
	}
}

// TestRestartWithoutDataDirForgets is the contrast: with no -data-dir the
// same restart starts from term 0 with an empty log.
func TestRestartWithoutDataDirForgets(t *testing.T) {
	first := startOverDir(t, "")
	first.elect(t)
	if code, _ := do(t, http.DefaultClient, "PUT", first.url+"/kv/a", "1"); code != http.StatusNoContent {
		t.Fatalf("PUT: status %d, want 204", code)
	}
	first.node.Stop()

	second := startOverDir(t, "")
	if st := second.node.Status(); st.Term != 0 || st.LastLogIndex != 0 {
		t.Errorf("node over a fresh in-memory persister has term %d, log index %d; want 0, 0", st.Term, st.LastLogIndex)
	}
}

// TestRestartFromSnapshot writes past the snapshot threshold, checks that the
// log was compacted, and restarts: the map comes back from the snapshot and
// the entries after it.
func TestRestartFromSnapshot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")

	first := startOverDirWithSnapshots(t, dir, 3)
	first.elect(t)
	want := map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": "5"}
	for _, k := range slices.Sorted(maps.Keys(want)) {
		if code, body := do(t, http.DefaultClient, "PUT", first.url+"/kv/"+k, want[k]); code != http.StatusNoContent {
			t.Fatalf("PUT %s: status %d %q, want 204", k, code, body)
		}
	}
	first.node.Stop() // waits for a snapshot in progress

	p := raft.NewFilePersister(filepath.Join(dir, stateFileName))
	t.Cleanup(func() { closePersister(p) })
	if base, _, err := p.LoadLogBase(); err != nil || base != 3 {
		t.Fatalf("LoadLogBase = (%d, %v), want 3: a snapshot at 6 (the no-op and five writes, a snapshot every 3), keeping the last 3 entries", base, err)
	}

	second := startOverDirWithSnapshots(t, dir, 3)
	if st := second.node.Status(); st.LastApplied != 6 {
		t.Errorf("restarted node has LastApplied %d, want 6 from the snapshot", st.LastApplied)
	}
	second.elect(t)
	for k, v := range want {
		if code, body := do(t, http.DefaultClient, "GET", second.url+"/kv/"+k, ""); code != http.StatusOK || body != v {
			t.Errorf("GET %s after the restart = %d %q, want 200 %q", k, code, body, v)
		}
	}
}
