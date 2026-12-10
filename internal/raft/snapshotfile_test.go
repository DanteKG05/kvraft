package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Tests of snapshot persistence (DECISIONS.md D025): the Persister's snapshot
// methods, and the file FilePersister keeps the snapshot in.

func snapshot(index, term int, data string) Snapshot {
	return Snapshot{LastIncludedIndex: index, LastIncludedTerm: term, Data: []byte(data)}
}

func sameSnapshot(a, b Snapshot) bool {
	return a.LastIncludedIndex == b.LastIncludedIndex && a.LastIncludedTerm == b.LastIncludedTerm &&
		bytes.Equal(a.Data, b.Data)
}

// storedSnapshot returns what p holds as the snapshot, failing the test on
// error.
func storedSnapshot(t *testing.T, p Persister) Snapshot {
	t.Helper()
	got, err := p.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	return got
}

func mustSaveSnapshot(t *testing.T, p Persister, s Snapshot) {
	t.Helper()
	if err := p.SaveSnapshot(s); err != nil {
		t.Fatalf("SaveSnapshot(%+v): %v", s, err)
	}
}

func TestPersisterSnapshotContract(t *testing.T) {
	for _, impl := range persisterImplementations {
		t.Run(impl.name, func(t *testing.T) {
			t.Run("replace", func(t *testing.T) { testPersisterSnapshot(t, impl.new(t)) })
			t.Run("copies", func(t *testing.T) { testPersisterSnapshotCopies(t, impl.new(t)) })
			t.Run("separate from state and log", func(t *testing.T) { testPersisterSnapshotSeparate(t, impl.new(t)) })
		})
	}
}

func testPersisterSnapshot(t *testing.T, p Persister) {
	if got, err := p.LoadSnapshot(); err != nil || got.LastIncludedIndex != 0 || got.LastIncludedTerm != 0 || got.Data != nil {
		t.Fatalf("LoadSnapshot on an empty persister = (%+v, %v), want the zero Snapshot", got, err)
	}

	steps := []struct {
		name    string
		s       Snapshot
		wantErr bool
		want    Snapshot // the stored snapshot afterwards
	}{
		{name: "index 0 before any snapshot", s: snapshot(0, 1, "x"), wantErr: true},
		{name: "first", s: snapshot(5, 2, "a long first state"), want: snapshot(5, 2, "a long first state")},
		{name: "shorter data replaces longer", s: snapshot(9, 3, "b"), want: snapshot(9, 3, "b")},
		// Ordering snapshots is the caller's business.
		{name: "an older one replaces too", s: snapshot(7, 3, "c"), want: snapshot(7, 3, "c")},
		{name: "index 0", s: snapshot(0, 3, "x"), wantErr: true, want: snapshot(7, 3, "c")},
		{name: "term 0", s: snapshot(8, 0, "x"), wantErr: true, want: snapshot(7, 3, "c")},
		{name: "negative index", s: snapshot(-1, 3, "x"), wantErr: true, want: snapshot(7, 3, "c")},
		{name: "negative term", s: snapshot(8, -1, "x"), wantErr: true, want: snapshot(7, 3, "c")},
		{name: "the zero value", s: Snapshot{}, wantErr: true, want: snapshot(7, 3, "c")},
		{name: "empty data", s: Snapshot{LastIncludedIndex: 10, LastIncludedTerm: 4, Data: []byte{}},
			want: Snapshot{LastIncludedIndex: 10, LastIncludedTerm: 4}},
		{name: "binary data", s: snapshot(math.MaxInt, math.MaxInt, "\x00\xff\n"),
			want: snapshot(math.MaxInt, math.MaxInt, "\x00\xff\n")},
	}
	for _, s := range steps {
		err := p.SaveSnapshot(s.s)
		if (err != nil) != s.wantErr {
			t.Errorf("%s: SaveSnapshot error = %v, want error: %v", s.name, err, s.wantErr)
		}
		got := storedSnapshot(t, p)
		if !sameSnapshot(got, s.want) {
			t.Errorf("%s: stored snapshot = %+v, want %+v", s.name, got, s.want)
		}
		if len(got.Data) == 0 && got.Data != nil {
			t.Errorf("%s: empty data loaded as %#v, want nil", s.name, got.Data)
		}
	}
}

// testPersisterSnapshotCopies checks that the persister shares no memory with
// its callers, in either direction.
func testPersisterSnapshotCopies(t *testing.T, p Persister) {
	in := snapshot(3, 1, "abc")
	mustSaveSnapshot(t, p, in)
	in.Data[0] = 'X'
	out := storedSnapshot(t, p)
	if want := snapshot(3, 1, "abc"); !sameSnapshot(out, want) {
		t.Errorf("stored snapshot changed with the caller's data: %+v, want %+v", out, want)
	}
	out.Data[0] = 'Y'
	_ = append(out.Data, "more"...)
	if got, want := storedSnapshot(t, p), snapshot(3, 1, "abc"); !sameSnapshot(got, want) {
		t.Errorf("stored snapshot changed with loaded data: %+v, want %+v", got, want)
	}
}

// testPersisterSnapshotSeparate checks that saving a snapshot leaves the
// state and the log alone, even a log the snapshot covers, and the other way
// round.
func testPersisterSnapshotSeparate(t *testing.T, p Persister) {
	state := PersistentState{CurrentTerm: 3, VotedFor: "n2"}
	if err := p.SaveState(state); err != nil {
		t.Fatal(err)
	}
	log := []LogEntry{entry(1, "a"), entry(3, "b")}
	mustAppend(t, p, 1, log...)
	mustSaveSnapshot(t, p, snapshot(2, 3, "ab"))
	if got, err := p.LoadState(); err != nil || got != state {
		t.Errorf("LoadState after SaveSnapshot = (%+v, %v), want %+v", got, err, state)
	}
	if got := storedLog(t, p); !sameEntries(got, log) {
		t.Errorf("stored log after SaveSnapshot = %s, want %s", formatLog(got), formatLog(log))
	}

	if err := p.SaveState(PersistentState{CurrentTerm: 4}); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, p, 1)
	if got, want := storedSnapshot(t, p), snapshot(2, 3, "ab"); !sameSnapshot(got, want) {
		t.Errorf("snapshot after state and log writes = %+v, want %+v", got, want)
	}
}

// TestFilePersisterSnapshotReopen: a new FilePersister on the same path, as a
// restarted process has, loads the last snapshot, a large one included.
func TestFilePersisterSnapshotReopen(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	want := Snapshot{LastIncludedIndex: 12, LastIncludedTerm: 4, Data: bytes.Repeat([]byte{0xAB, 0}, 1<<20)}
	mustSaveSnapshot(t, p, snapshot(5, 2, "old"))
	mustSaveSnapshot(t, p, want)
	got := storedSnapshot(t, NewFilePersister(path))
	if !sameSnapshot(got, want) {
		t.Errorf("reloaded snapshot: index %d, term %d, %d bytes; want %d, %d, %d bytes",
			got.LastIncludedIndex, got.LastIncludedTerm, len(got.Data),
			want.LastIncludedIndex, want.LastIncludedTerm, len(want.Data))
	}
}

// TestFilePersisterSnapshotFormat pins the file's name and bytes: it is meant
// to outlive this version of the code (D025).
func TestFilePersisterSnapshotFormat(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	mustSaveSnapshot(t, p, snapshot(258, 3, "ab"))
	got := readFile(t, path+".snapshot")
	want := withCRC([]byte("KVRN\x01" +
		"\x00\x00\x00\x00\x00\x00\x01\x02" + // last included index
		"\x00\x00\x00\x00\x00\x00\x00\x03" + // last included term
		"\x00\x00\x00\x00\x00\x00\x00\x02" + // data length
		"ab"))
	if !bytes.Equal(got, want) {
		t.Errorf("file = % x\nwant   % x", got, want)
	}
	if len(got) != 33+2 {
		t.Errorf("record is %d bytes, want 33+len(data) = 35", len(got))
	}
	fi, err := os.Stat(path + ".snapshot")
	if err != nil {
		t.Fatal(err)
	}
	if mode := fi.Mode().Perm(); mode != 0o600 {
		t.Errorf("snapshot file mode = %v, want 0600", mode)
	}
}

func TestFilePersisterCorruptSnapshot(t *testing.T) {
	good, err := encodeSnapshot(snapshot(5, 2, "state"))
	if err != nil {
		t.Fatal(err)
	}
	flipped := bytes.Clone(good)
	flipped[len(flipped)-6] ^= 0x01 // a bit of the data

	// Records that are well-formed except for one field, with a valid
	// checksum, so the field's own check is what rejects them.
	record := func(version byte, index, term, n uint64, data string) []byte {
		b := append([]byte(snapshotMagic), version)
		b = binary.BigEndian.AppendUint64(b, index)
		b = binary.BigEndian.AppendUint64(b, term)
		b = binary.BigEndian.AppendUint64(b, n)
		return withCRC(append(b, data...))
	}

	tests := []struct {
		name string
		data []byte
	}{
		{"empty file", nil},
		{"shorter than a header", good[:20]},
		{"truncated data", good[:len(good)-6]},
		{"truncated checksum", good[:len(good)-1]},
		{"trailing byte", append(bytes.Clone(good), 0)},
		{"flipped bit", flipped},
		{"wrong magic", withCRC([]byte("XXXX\x01" + strings.Repeat("\x00", 24)))},
		{"unknown version", record(2, 1, 1, 0, "")},
		{"index 0", record(snapshotVersion, 0, 1, 0, "")},
		{"term 0", record(snapshotVersion, 1, 0, 0, "")},
		{"index beyond int", record(snapshotVersion, math.MaxInt+1, 1, 0, "")},
		{"term beyond int", record(snapshotVersion, 1, math.MaxInt+1, 0, "")},
		{"data shorter than its length", record(snapshotVersion, 1, 1, 5, "ab")},
		{"data longer than its length", record(snapshotVersion, 1, 1, 1, "ab")},
		{"huge data length", record(snapshotVersion, 1, 1, math.MaxUint64, "ab")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := statePath(t)
			if err := os.WriteFile(path+".snapshot", tt.data, 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := NewFilePersister(path).LoadSnapshot()
			if !errors.Is(err, errCorruptSnapshot) {
				t.Fatalf("LoadSnapshot = (%+v, %v), want an error wrapping errCorruptSnapshot", got, err)
			}
			if !strings.Contains(err.Error(), path+".snapshot") {
				t.Errorf("error %q does not name the file", err)
			}
			if got.LastIncludedIndex != 0 || got.LastIncludedTerm != 0 || got.Data != nil {
				t.Errorf("LoadSnapshot returned %+v with its error, want the zero Snapshot", got)
			}
		})
	}
}

// TestFilePersisterUnreadableSnapshot is an I/O error that is not corruption:
// the snapshot's path is a directory.
func TestFilePersisterUnreadableSnapshot(t *testing.T) {
	path := statePath(t)
	if err := os.Mkdir(path+".snapshot", 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFilePersister(path).LoadSnapshot(); err == nil || errors.Is(err, errCorruptSnapshot) {
		t.Errorf("LoadSnapshot of a directory = %v, want a read error", err)
	}
}

// TestFilePersisterFailedSnapshotSaveKeepsOld fails a save before the rename
// in two ways and checks that the previous snapshot is still there.
func TestFilePersisterFailedSnapshotSaveKeepsOld(t *testing.T) {
	old := snapshot(5, 2, "old")

	t.Run("temporary file cannot be created", func(t *testing.T) {
		p := NewFilePersister(statePath(t))
		mustSaveSnapshot(t, p, old)
		if err := os.Mkdir(p.snapshotPath()+".tmp", 0o700); err != nil {
			t.Fatal(err)
		}
		if err := p.SaveSnapshot(snapshot(9, 3, "new")); err == nil {
			t.Fatal("SaveSnapshot succeeded although the temporary file could not be created")
		}
		if got := storedSnapshot(t, p); !sameSnapshot(got, old) {
			t.Errorf("after a failed save LoadSnapshot = %+v, want the old %+v", got, old)
		}
	})

	// A crash after the temporary file was started leaves it behind: loading
	// ignores it and the next save replaces it.
	t.Run("leftover temporary file", func(t *testing.T) {
		p := NewFilePersister(statePath(t))
		mustSaveSnapshot(t, p, old)
		if err := os.WriteFile(p.snapshotPath()+".tmp", []byte("half a rec"), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := storedSnapshot(t, p); !sameSnapshot(got, old) {
			t.Fatalf("with a leftover temporary file LoadSnapshot = %+v, want %+v", got, old)
		}
		next := snapshot(9, 3, "new")
		mustSaveSnapshot(t, p, next)
		if got := storedSnapshot(t, p); !sameSnapshot(got, next) {
			t.Errorf("LoadSnapshot = %+v, want %+v", got, next)
		}
		if _, err := os.Stat(p.snapshotPath() + ".tmp"); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("temporary file still exists after SaveSnapshot: %v", err)
		}
	})

	t.Run("rename fails", func(t *testing.T) {
		p := NewFilePersister(statePath(t))
		if err := os.MkdirAll(filepath.Join(p.snapshotPath(), "inner"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := p.SaveSnapshot(old); err == nil {
			t.Fatal("SaveSnapshot succeeded although the destination is a non-empty directory")
		}
		if _, err := os.Stat(p.snapshotPath() + ".tmp"); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("temporary file left behind after a failed rename: %v", err)
		}
	})

	t.Run("missing directory", func(t *testing.T) {
		p := NewFilePersister(filepath.Join(t.TempDir(), "no-such-dir", "state"))
		if err := p.SaveSnapshot(old); err == nil {
			t.Error("SaveSnapshot succeeded in a directory that does not exist")
		}
		if got := storedSnapshot(t, p); !sameSnapshot(got, Snapshot{}) {
			t.Errorf("LoadSnapshot = %+v, want the zero Snapshot", got)
		}
	})
}

// TestFilePersisterSnapshotDoesNotWaitForLog holds the lock that state and
// log writes take and checks that the snapshot methods still complete (D025).
func TestFilePersisterSnapshotDoesNotWaitForLog(t *testing.T) {
	p := NewFilePersister(statePath(t))
	p.mu.Lock()
	defer p.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		err := p.SaveSnapshot(snapshot(1, 1, "x"))
		if err == nil {
			_, err = p.LoadSnapshot()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	// Only a failing run waits this long.
	case <-time.After(10 * time.Second):
		t.Fatal("a snapshot save or load waited for the state and log lock")
	}
}

// TestFilePersisterConcurrentSnapshots checks, under -race, that snapshot
// saves and loads running next to state and log writes never see a torn or
// mixed snapshot.
func TestFilePersisterConcurrentSnapshots(t *testing.T) {
	p := NewFilePersister(statePath(t))
	t.Cleanup(func() { _ = p.Close() })
	var wg sync.WaitGroup
	for g := 1; g <= 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if err := p.SaveSnapshot(snapshot(g, g, strings.Repeat("x", g*1000))); err != nil {
					t.Errorf("SaveSnapshot: %v", err)
					return
				}
				got, err := p.LoadSnapshot()
				if err != nil {
					t.Errorf("LoadSnapshot: %v", err)
					return
				}
				if got.LastIncludedTerm != got.LastIncludedIndex || len(got.Data) != got.LastIncludedIndex*1000 {
					t.Errorf("LoadSnapshot = index %d, term %d, %d bytes: fields from different saves",
						got.LastIncludedIndex, got.LastIncludedTerm, len(got.Data))
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 20; i++ {
			if err := p.SaveState(PersistentState{CurrentTerm: i}); err != nil {
				t.Errorf("SaveState: %v", err)
				return
			}
			if err := p.AppendEntries(i, []LogEntry{entry(i, "e")}); err != nil {
				t.Errorf("AppendEntries: %v", err)
				return
			}
		}
	}()
	wg.Wait()
}
