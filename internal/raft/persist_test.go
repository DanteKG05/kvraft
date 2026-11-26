package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestMemoryPersister(t *testing.T) {
	var p MemoryPersister // the zero value is ready to use
	if got, err := p.LoadState(); err != nil || got != (PersistentState{}) {
		t.Fatalf("LoadState on empty persister = (%+v, %v), want zero state", got, err)
	}
	for _, s := range []PersistentState{{CurrentTerm: 1, VotedFor: "n2"}, {CurrentTerm: 2}} {
		if err := p.SaveState(s); err != nil {
			t.Fatal(err)
		}
		if got, err := p.LoadState(); err != nil || got != s {
			t.Errorf("LoadState after SaveState(%+v) = (%+v, %v)", s, got, err)
		}
	}
}

// statePath returns a path for a FilePersister in a fresh directory.
func statePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "state")
}

// withCRC returns body followed by its CRC-32, as a valid record ends.
func withCRC(body []byte) []byte {
	return binary.BigEndian.AppendUint32(body, crc32.ChecksumIEEE(body))
}

func TestFilePersisterRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		s    PersistentState
	}{
		{"zero", PersistentState{}},
		{"term without a vote", PersistentState{CurrentTerm: 7}},
		{"term and vote", PersistentState{CurrentTerm: 3, VotedFor: "n2"}},
		{"largest term", PersistentState{CurrentTerm: math.MaxInt, VotedFor: "n1"}},
		{"binary vote", PersistentState{CurrentTerm: 1, VotedFor: "a\x00b\xff\n"}},
		{"long vote", PersistentState{CurrentTerm: 1, VotedFor: strings.Repeat("x", 100_000)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewFilePersister(statePath(t))
			if err := p.SaveState(tt.s); err != nil {
				t.Fatal(err)
			}
			if got, err := p.LoadState(); err != nil || got != tt.s {
				t.Errorf("LoadState = (%+v, %v), want %+v", got, err, tt.s)
			}
			// A new FilePersister on the same path is what a restarted process has.
			if got, err := NewFilePersister(p.path).LoadState(); err != nil || got != tt.s {
				t.Errorf("LoadState after reopening = (%+v, %v), want %+v", got, err, tt.s)
			}
		})
	}
}

func TestFilePersisterOverwrites(t *testing.T) {
	p := NewFilePersister(statePath(t))
	for _, s := range []PersistentState{{CurrentTerm: 1, VotedFor: "n2"}, {CurrentTerm: 2}, {CurrentTerm: 2, VotedFor: "n3"}} {
		if err := p.SaveState(s); err != nil {
			t.Fatal(err)
		}
		if got, err := p.LoadState(); err != nil || got != s {
			t.Errorf("LoadState after SaveState(%+v) = (%+v, %v)", s, got, err)
		}
	}
}

func TestFilePersisterMissingFile(t *testing.T) {
	p := NewFilePersister(statePath(t))
	if got, err := p.LoadState(); err != nil || got != (PersistentState{}) {
		t.Fatalf("LoadState without a file = (%+v, %v), want the zero state", got, err)
	}
	if _, err := os.Stat(p.path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("LoadState created the file: Stat error = %v", err)
	}
}

// TestFilePersisterFormat pins the bytes of a record: the file is meant to
// outlive this version of the code (D015).
func TestFilePersisterFormat(t *testing.T) {
	p := NewFilePersister(statePath(t))
	if err := p.SaveState(PersistentState{CurrentTerm: 3, VotedFor: "n2"}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(p.path)
	if err != nil {
		t.Fatal(err)
	}
	want := withCRC([]byte("KVRS\x01" + "\x00\x00\x00\x00\x00\x00\x00\x03" + "\x00\x00\x00\x02" + "n2"))
	if !bytes.Equal(got, want) {
		t.Errorf("file = % x\nwant   % x", got, want)
	}
	if len(got) != 21+2 {
		t.Errorf("record is %d bytes, want 21+len(votedFor) = 23", len(got))
	}
}

func TestFilePersisterCorruptFile(t *testing.T) {
	good, err := encodeState(PersistentState{CurrentTerm: 5, VotedFor: "n3"})
	if err != nil {
		t.Fatal(err)
	}
	flipped := bytes.Clone(good)
	flipped[len(flipped)-6] ^= 0x01 // a bit of votedFor

	// Records that are well-formed except for one field, with a valid
	// checksum, so the field's own check is what rejects them.
	record := func(version byte, term uint64, n uint32, vote string) []byte {
		b := append([]byte(stateMagic), version)
		b = binary.BigEndian.AppendUint64(b, term)
		b = binary.BigEndian.AppendUint32(b, n)
		return withCRC(append(b, vote...))
	}

	tests := []struct {
		name string
		data []byte
	}{
		{"empty file", nil},
		{"shorter than a header", good[:10]},
		{"truncated vote", good[:len(good)-3]},
		{"truncated checksum", good[:len(good)-1]},
		{"trailing byte", append(bytes.Clone(good), 0)},
		{"flipped bit", flipped},
		{"wrong magic", withCRC([]byte("XXXX\x01" + strings.Repeat("\x00", 12)))},
		{"unknown version", record(2, 1, 0, "")},
		{"term beyond int", record(stateVersion, math.MaxInt+1, 0, "")},
		{"vote shorter than its length", record(stateVersion, 1, 5, "n2")},
		{"vote longer than its length", record(stateVersion, 1, 1, "n2")},
		{"huge vote length", record(stateVersion, 1, math.MaxUint32, "n2")},
		{"plain text", []byte("term=5 votedFor=n3\n")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := statePath(t)
			if err := os.WriteFile(path, tt.data, 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := NewFilePersister(path).LoadState()
			if !errors.Is(err, errCorruptState) {
				t.Errorf("LoadState = (%+v, %v), want an error wrapping errCorruptState", got, err)
			}
			if !strings.Contains(fmt.Sprint(err), path) {
				t.Errorf("error %q does not name the file", err)
			}
		})
	}
}

// TestFilePersisterUnreadable is an I/O error that is not corruption: the
// path is a directory.
func TestFilePersisterUnreadable(t *testing.T) {
	dir := t.TempDir()
	if _, err := NewFilePersister(dir).LoadState(); err == nil || errors.Is(err, errCorruptState) {
		t.Errorf("LoadState of a directory = %v, want a read error", err)
	}
}

func TestFilePersisterSaveRejectsNegativeTerm(t *testing.T) {
	p := NewFilePersister(statePath(t))
	old := PersistentState{CurrentTerm: 2, VotedFor: "n2"}
	if err := p.SaveState(old); err != nil {
		t.Fatal(err)
	}
	if err := p.SaveState(PersistentState{CurrentTerm: -1}); err == nil {
		t.Fatal("SaveState accepted a negative term")
	}
	if got, err := p.LoadState(); err != nil || got != old {
		t.Errorf("after a rejected save LoadState = (%+v, %v), want the old %+v", got, err, old)
	}
}

// TestFilePersisterFailedSaveKeepsOldRecord makes the temporary file
// impossible to create (a directory has its name), so SaveState fails
// before it touches the real file.
func TestFilePersisterFailedSaveKeepsOldRecord(t *testing.T) {
	p := NewFilePersister(statePath(t))
	old := PersistentState{CurrentTerm: 2, VotedFor: "n2"}
	if err := p.SaveState(old); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(p.path+".tmp", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := p.SaveState(PersistentState{CurrentTerm: 3}); err == nil {
		t.Fatal("SaveState succeeded although the temporary file could not be created")
	}
	if got, err := p.LoadState(); err != nil || got != old {
		t.Errorf("after a failed save LoadState = (%+v, %v), want the old %+v", got, err, old)
	}
}

// TestFilePersisterRenameFailureRemovesTempFile makes the rename fail (the
// real path is a non-empty directory) after the temporary file was written
// and synced: SaveState must report it and not leave the temporary file.
func TestFilePersisterRenameFailureRemovesTempFile(t *testing.T) {
	p := NewFilePersister(statePath(t))
	if err := os.MkdirAll(filepath.Join(p.path, "inner"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := p.SaveState(PersistentState{CurrentTerm: 1}); err == nil {
		t.Fatal("SaveState succeeded although the destination is a non-empty directory")
	}
	if _, err := os.Stat(p.path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temporary file left behind after a failed rename: %v", err)
	}
}

// TestFilePersisterLeftoverTempFileMode: a leftover temporary file with
// looser permissions does not carry them to the real file.
func TestFilePersisterLeftoverTempFileMode(t *testing.T) {
	p := NewFilePersister(statePath(t))
	if err := os.WriteFile(p.path+".tmp", []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := p.SaveState(PersistentState{CurrentTerm: 1}); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p.path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := fi.Mode().Perm(); mode != 0o600 {
		t.Errorf("state file mode = %v, want 0600", mode)
	}
}

func TestFilePersisterMissingDirectory(t *testing.T) {
	p := NewFilePersister(filepath.Join(t.TempDir(), "no-such-dir", "state"))
	if err := p.SaveState(PersistentState{CurrentTerm: 1}); err == nil {
		t.Error("SaveState succeeded in a directory that does not exist")
	}
	if got, err := p.LoadState(); err != nil || got != (PersistentState{}) {
		t.Errorf("LoadState = (%+v, %v), want the zero state", got, err)
	}
}

// TestFilePersisterLeftoverTempFile is what a crash between creating the
// temporary file and renaming it leaves behind: LoadState must ignore it,
// and the next SaveState must replace it and leave none.
func TestFilePersisterLeftoverTempFile(t *testing.T) {
	p := NewFilePersister(statePath(t))
	old := PersistentState{CurrentTerm: 4, VotedFor: "n2"}
	if err := p.SaveState(old); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.path+".tmp", []byte("half a rec"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := p.LoadState(); err != nil || got != old {
		t.Fatalf("LoadState with a leftover temporary file = (%+v, %v), want %+v", got, err, old)
	}
	next := PersistentState{CurrentTerm: 5}
	if err := p.SaveState(next); err != nil {
		t.Fatal(err)
	}
	if got, err := p.LoadState(); err != nil || got != next {
		t.Errorf("LoadState = (%+v, %v), want %+v", got, err, next)
	}
	if _, err := os.Stat(p.path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temporary file still exists after SaveState: %v", err)
	}
}

// TestFilePersisterConcurrentSaves checks, under -race, that saves from
// several goroutines never leave a torn file: after each one the file is a
// valid record and the last load is one of the saved states.
func TestFilePersisterConcurrentSaves(t *testing.T) {
	p := NewFilePersister(statePath(t))
	var wg sync.WaitGroup
	for g := 1; g <= 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if err := p.SaveState(PersistentState{CurrentTerm: g, VotedFor: "n" + strings.Repeat("x", g)}); err != nil {
					t.Errorf("SaveState: %v", err)
					return
				}
				got, err := p.LoadState()
				if err != nil {
					t.Errorf("LoadState: %v", err)
					return
				}
				if want := "n" + strings.Repeat("x", got.CurrentTerm); got.VotedFor != want {
					t.Errorf("LoadState = %+v: term and vote are from different saves", got)
					return
				}
			}
		}()
	}
	wg.Wait()
	// All saves share one temporary name; the mutex is what keeps them apart.
	if _, err := os.Stat(p.path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temporary file left behind after concurrent saves: %v", err)
	}
}

// TestFilePersisterRestartKeepsVote is TestRestartKeepsVote over a file:
// the second node gets a new FilePersister, as a restarted process would.
func TestFilePersisterRestartKeepsVote(t *testing.T) {
	path := statePath(t)
	cfg := validConfig()
	cfg.Persister = NewFilePersister(path)
	cfg.Logger = slog.New(slog.DiscardHandler)

	before, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if r := before.HandleRequestVote(RequestVoteArgs{Term: 4, CandidateID: "n2"}); !r.VoteGranted {
		t.Fatalf("first vote not granted: %+v", r)
	}

	cfg.Persister = NewFilePersister(path)
	after, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s := after.Status(); s.Term != 4 || s.VotedFor != "n2" || s.Role != Follower {
		t.Errorf("restarted node: (term, votedFor, role) = (%d, %q, %v), want (4, \"n2\", follower)", s.Term, s.VotedFor, s.Role)
	}
	if r := after.HandleRequestVote(RequestVoteArgs{Term: 4, CandidateID: "n3"}); r.VoteGranted {
		t.Error("restarted node voted twice in term 4")
	}
	if r := after.HandleRequestVote(RequestVoteArgs{Term: 4, CandidateID: "n2"}); !r.VoteGranted {
		t.Error("restarted node refused to repeat its vote for n2 in term 4")
	}
}

// TestNewNodeRefusesCorruptStateFile: a node must not start with an empty
// state when its file is damaged, since it may have voted in that term.
func TestNewNodeRefusesCorruptStateFile(t *testing.T) {
	path := statePath(t)
	if err := os.WriteFile(path, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := validConfig()
	cfg.Persister = NewFilePersister(path)
	if n, err := NewNode(cfg); err == nil || n != nil || !errors.Is(err, errCorruptState) {
		t.Errorf("NewNode = (%v, %v), want nil node and an error wrapping errCorruptState", n, err)
	}
}
