package raft

import (
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
)

// Tests for a FilePersister whose disk fails at one step of replacing a file:
// the write, the fsync of the temporary file, the rename, or the fsync of the
// directory (D015). The first three happen before the real file changes, so
// the old contents must survive; the last comes after the rename, so a reload
// finds the old record or the new one.

// tempFault is the step of replacing a file that a faultyTemp fails.
type tempFault string

const (
	faultWrite  tempFault = "write"
	faultFsync  tempFault = "fsync"
	faultRename tempFault = "rename"
)

// errInjected is what a faultyTemp returns from a failed write or fsync.
var errInjected = errors.New("injected disk failure")

// faultyTemp wraps the temporary file of replaceFile and makes one step fail.
type faultyTemp struct {
	tempFile
	path string
	mode tempFault
}

func (f *faultyTemp) Write(b []byte) (int, error) {
	if f.mode == faultWrite {
		// A write that got part of the way, as a full disk does.
		n, _ := f.tempFile.Write(b[:len(b)/2])
		return n, errInjected
	}
	return f.tempFile.Write(b)
}

func (f *faultyTemp) Sync() error {
	if f.mode == faultFsync {
		return errInjected
	}
	return f.tempFile.Sync()
}

// Close removes the file in rename mode, so that the rename that follows has
// nothing to move and fails, with the real file still in place. Because the
// wrapper removes the file itself, this mode does not test replaceFile's
// cleanup of a temporary file; the write and fsync modes do.
func (f *faultyTemp) Close() error {
	err := f.tempFile.Close()
	if f.mode == faultRename {
		_ = os.Remove(f.path)
	}
	return err
}

// failTemp makes every file replacement of p fail in mode until healTemp.
func failTemp(p *FilePersister, mode tempFault) {
	p.openTemp = func(path string) (tempFile, error) {
		f, err := openTemp(path)
		if err != nil {
			return nil, err
		}
		return &faultyTemp{tempFile: f, path: path, mode: mode}, nil
	}
}

func healTemp(p *FilePersister) { p.openTemp = openTemp }

// failedBeforeRename are the failures that leave the real file untouched.
var failedBeforeRename = []tempFault{faultWrite, faultFsync, faultRename}

// wantFault fails the test unless err is the failure that mode injects: the
// injected error for a write or an fsync, a missing source file for a rename.
// Without it a failure at another step (an open, a chmod) would pass too.
func wantFault(t *testing.T, mode tempFault, err error) {
	t.Helper()
	want := errInjected
	if mode == faultRename {
		want = os.ErrNotExist
	}
	if !errors.Is(err, want) {
		t.Errorf("error = %v, want one wrapping %v", err, want)
	}
}

// noTempFile fails the test if a temporary file is left at path+".tmp".
func noTempFile(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temporary file left behind: %v", err)
	}
}

func TestFilePersisterSaveStateSyncFailures(t *testing.T) {
	old := PersistentState{CurrentTerm: 2, VotedFor: "n2"}
	next := PersistentState{CurrentTerm: 3, VotedFor: "n3"}
	load := func(t *testing.T, p *FilePersister) PersistentState {
		t.Helper()
		s, err := p.LoadState()
		if err != nil {
			t.Fatalf("LoadState: %v", err)
		}
		return s
	}

	for _, mode := range failedBeforeRename {
		t.Run(string(mode)+" fails", func(t *testing.T) {
			path := statePath(t)
			p := NewFilePersister(path)
			if err := p.SaveState(old); err != nil {
				t.Fatal(err)
			}
			failTemp(p, mode)
			err := p.SaveState(next)
			if err == nil {
				t.Fatal("SaveState succeeded although the disk failed")
			}
			wantFault(t, mode, err)
			if got := load(t, p); got != old {
				t.Errorf("LoadState after the failure = %+v, want the old %+v", got, old)
			}
			if got := load(t, NewFilePersister(path)); got != old {
				t.Errorf("a restarted persister reads %+v, want the old %+v", got, old)
			}
			noTempFile(t, path)

			healTemp(p)
			if err := p.SaveState(next); err != nil {
				t.Fatal(err)
			}
			if got := load(t, NewFilePersister(path)); got != next {
				t.Errorf("after recovering LoadState = %+v, want %+v", got, next)
			}
		})
	}

	t.Run("fsync fails with no earlier record", func(t *testing.T) {
		path := statePath(t)
		p := NewFilePersister(path)
		failTemp(p, faultFsync)
		err := p.SaveState(next)
		if err == nil {
			t.Fatal("SaveState succeeded although the disk failed")
		}
		wantFault(t, faultFsync, err)
		if got := load(t, NewFilePersister(path)); got != (PersistentState{}) {
			t.Errorf("LoadState = %+v, want the zero state of a node that never saved", got)
		}
		noTempFile(t, path)
	})

	t.Run("directory fsync fails", func(t *testing.T) {
		path := statePath(t)
		p := NewFilePersister(path)
		if err := p.SaveState(old); err != nil {
			t.Fatal(err)
		}
		failure := errors.New("directory fsync failed")
		p.syncDir = func(string) error { return failure }
		err := p.SaveState(next)
		if !errors.Is(err, errRenameNotSynced) || !errors.Is(err, failure) {
			t.Fatalf("SaveState error = %v, want errRenameNotSynced wrapping the fsync error", err)
		}
		// The rename has happened, so the file holds the new record; it is
		// the old one only if a crash undoes the rename. A new persister
		// may therefore read either, without an error (D015).
		if got := load(t, p); got != next {
			t.Errorf("the same persister reads %+v, want %+v, which the rename put in place", got, next)
		}
		if got := load(t, NewFilePersister(path)); got != old && got != next {
			t.Errorf("a restarted persister reads %+v, want %+v or %+v", got, old, next)
		}
		noTempFile(t, path)

		// The next save does not depend on the failed one.
		p.syncDir = syncDir
		if err := p.SaveState(old); err != nil {
			t.Fatal(err)
		}
		if got := load(t, NewFilePersister(path)); got != old {
			t.Errorf("after recovering LoadState = %+v, want %+v", got, old)
		}
	})
}

// TestFilePersisterSaveSnapshotSyncFailures is the same for SaveSnapshot,
// which shares replaceFile with SaveState (D025).
func TestFilePersisterSaveSnapshotSyncFailures(t *testing.T) {
	old := snapshot(5, 2, "old")
	next := snapshot(9, 3, "new")

	for _, mode := range failedBeforeRename {
		t.Run(string(mode)+" fails", func(t *testing.T) {
			path := statePath(t)
			p := NewFilePersister(path)
			mustSaveSnapshot(t, p, old)
			failTemp(p, mode)
			err := p.SaveSnapshot(next)
			if err == nil {
				t.Fatal("SaveSnapshot succeeded although the disk failed")
			}
			wantFault(t, mode, err)
			if got := storedSnapshot(t, p); !sameSnapshot(got, old) {
				t.Errorf("LoadSnapshot after the failure = %+v, want the old %+v", got, old)
			}
			if got := storedSnapshot(t, NewFilePersister(path)); !sameSnapshot(got, old) {
				t.Errorf("a restarted persister reads %+v, want the old %+v", got, old)
			}
			noTempFile(t, p.snapshotPath())

			healTemp(p)
			mustSaveSnapshot(t, p, next)
			if got := storedSnapshot(t, NewFilePersister(path)); !sameSnapshot(got, next) {
				t.Errorf("after recovering LoadSnapshot = %+v, want %+v", got, next)
			}
		})
	}

	t.Run("directory fsync fails", func(t *testing.T) {
		path := statePath(t)
		p := NewFilePersister(path)
		mustSaveSnapshot(t, p, old)
		failure := errors.New("directory fsync failed")
		p.syncDir = func(string) error { return failure }
		err := p.SaveSnapshot(next)
		if !errors.Is(err, errRenameNotSynced) || !errors.Is(err, failure) {
			t.Fatalf("SaveSnapshot error = %v, want errRenameNotSynced wrapping the fsync error", err)
		}
		if got := storedSnapshot(t, p); !sameSnapshot(got, next) {
			t.Errorf("the same persister reads %+v, want %+v, which the rename put in place", got, next)
		}
		got := storedSnapshot(t, NewFilePersister(path))
		if !sameSnapshot(got, old) && !sameSnapshot(got, next) {
			t.Errorf("a restarted persister reads %+v, want %+v or %+v", got, old, next)
		}
		noTempFile(t, p.snapshotPath())

		p.syncDir = syncDir
		mustSaveSnapshot(t, p, old)
		if got := storedSnapshot(t, NewFilePersister(path)); !sameSnapshot(got, old) {
			t.Errorf("after recovering LoadSnapshot = %+v, want %+v", got, old)
		}
	})
}

// TestFilePersisterLogReplacementSyncFailures: a compaction that fails before
// its rename leaves the log as it was and does not stop later writes, unlike
// one that fails after it (TestFilePersisterUnsyncedCompaction).
func TestFilePersisterLogReplacementSyncFailures(t *testing.T) {
	a, b, c := entry(1, "a"), entry(1, "b"), entry(2, "c")
	for _, mode := range failedBeforeRename {
		t.Run(string(mode)+" fails", func(t *testing.T) {
			path := statePath(t)
			p := NewFilePersister(path)
			mustAppend(t, p, 1, a, b)
			failTemp(p, mode)
			err := p.CompactLog(1)
			if err == nil {
				t.Fatal("CompactLog succeeded although the disk failed")
			}
			wantFault(t, mode, err)
			checkLog(t, p, 0, 0, a, b)
			checkLog(t, NewFilePersister(path), 0, 0, a, b)
			noTempFile(t, path+".log")

			mustAppend(t, p, 3, c)
			checkLog(t, NewFilePersister(path), 0, 0, a, b, c)
			healTemp(p)
			if err := p.CompactLog(2); err != nil {
				t.Fatal(err)
			}
			checkLog(t, NewFilePersister(path), 2, 1, c)
		})
	}
}

// TestFilePersisterFirstAppendSyncFailure: the first write creates the log
// file and fsyncs the directory so that the file itself survives a crash. If
// that fails, nothing is stored, and the next call starts the file again.
func TestFilePersisterFirstAppendSyncFailure(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	a, b := entry(1, "a"), entry(1, "b")
	p.syncDir = func(string) error { return errors.New("directory fsync failed") }
	if err := p.AppendEntries(1, []LogEntry{a}); err == nil {
		t.Fatal("AppendEntries succeeded although the directory fsync failed")
	}
	checkLog(t, NewFilePersister(path), 0, 0)

	p.syncDir = syncDir
	mustAppend(t, p, 1, a, b)
	checkLog(t, NewFilePersister(path), 0, 0, a, b)
}

// closeCounter counts the Close calls on a log file.
type closeCounter struct {
	logFile
	closed int
}

func (c *closeCounter) Close() error {
	c.closed++
	return c.logFile.Close()
}

// TestFilePersisterFirstAppendHeaderFailure: the first write creates the log
// file, writes its header and fsyncs it before the directory. If the header
// write stops half way or the fsync fails, nothing is stored, the file is
// closed, the same persister and a new one both see an empty log, and the
// next call, with the disk healthy, writes the header again and stores its
// entries (D045).
func TestFilePersisterFirstAppendHeaderFailure(t *testing.T) {
	tests := []struct {
		name                string
		failWrite, failSync bool
		want                string // part of the error AppendEntries returns: the injected failure stopped the call
		headerBytes         int64  // what the failed call leaves in the file
	}{
		{"write", true, false, "disk full", int64(logHeaderSize) / 2}, // failingFile writes half
		{"fsync", false, true, "fsync failed", int64(logHeaderSize)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := statePath(t)
			p := NewFilePersister(path)
			a, b := entry(1, "a"), entry(1, "b")
			var files []*closeCounter
			p.openLog = func(path string) (logFile, error) {
				f, err := openLog(path)
				if err != nil {
					return nil, err
				}
				c := &closeCounter{logFile: &failingFile{logFile: f, failWrite: tt.failWrite, failSync: tt.failSync}}
				files = append(files, c)
				return c, nil
			}

			err := p.AppendEntries(1, []LogEntry{a})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("AppendEntries with a failing header %s: error = %v, want one containing %q", tt.name, err, tt.want)
			}
			if len(files) != 1 || files[0].closed != 1 {
				t.Errorf("after the failed call: %d files opened, closes = %v, want one file, closed once", len(files), files)
			}
			if got := len(readFile(t, path+".log")); int64(got) != tt.headerBytes {
				t.Errorf("log file holds %d bytes after the failure, want %d", got, tt.headerBytes)
			}
			checkLog(t, p, 0, 0)
			checkLog(t, NewFilePersister(path), 0, 0)

			// The disk is healthy again: the next call opens the file
			// afresh, and truncates and rewrites what the failure left.
			p.openLog = openLog
			mustAppend(t, p, 1, a, b)
			checkLog(t, p, 0, 0, a, b)
			checkLog(t, NewFilePersister(path), 0, 0, a, b)
		})
	}
}

// TestNodeRefusesVoteItCouldNotSync: a node whose save of the vote fails at an
// fsync denies the vote and keeps its old term and vote, whichever record the
// file then holds, and a node restarted over the file never votes twice in a
// term (§5.2).
func TestNodeRefusesVoteItCouldNotSync(t *testing.T) {
	old := PersistentState{CurrentTerm: 3, VotedFor: "n2"}
	next := PersistentState{CurrentTerm: 4, VotedFor: "n3"}
	tests := []struct {
		name   string
		inject func(p *FilePersister)
		heal   func(p *FilePersister)
		// stored lists what the file may hold after the failure.
		stored []PersistentState
	}{
		{
			"file fsync",
			func(p *FilePersister) { failTemp(p, faultFsync) },
			healTemp,
			[]PersistentState{old},
		},
		{
			"directory fsync",
			func(p *FilePersister) { p.syncDir = func(string) error { return errors.New("directory fsync failed") } },
			func(p *FilePersister) { p.syncDir = syncDir },
			[]PersistentState{old, next}, // the rename happened, a crash may undo it
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := statePath(t)
			p := NewFilePersister(path)
			cfg := validConfig()
			cfg.Persister = p
			cfg.Logger = slog.New(slog.DiscardHandler)
			n, err := NewNode(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if r := n.HandleRequestVote(RequestVoteArgs{Term: old.CurrentTerm, CandidateID: old.VotedFor}); !r.VoteGranted {
				t.Fatalf("first vote not granted: %+v", r)
			}

			tt.inject(p)
			args := RequestVoteArgs{Term: next.CurrentTerm, CandidateID: next.VotedFor}
			if r := n.HandleRequestVote(args); r.VoteGranted {
				t.Fatalf("vote granted although it could not be saved: %+v", r)
			}
			if s := n.Status(); s.Term != old.CurrentTerm || s.VotedFor != old.VotedFor || s.Role != Follower {
				t.Errorf("after the failed save: (term, votedFor, role) = (%d, %q, %v), want unchanged (%d, %q, follower)",
					s.Term, s.VotedFor, s.Role, old.CurrentTerm, old.VotedFor)
			}

			// A restart reads what the file holds, which has to be one of the
			// two records, and the restarted node then holds that vote.
			got, err := NewFilePersister(path).LoadState()
			if err != nil {
				t.Fatalf("LoadState after the failure: %v", err)
			}
			if !containsState(tt.stored, got) {
				t.Fatalf("file holds %+v, want one of %+v", got, tt.stored)
			}
			rcfg := validConfig()
			rcfg.Persister = NewFilePersister(path)
			rcfg.Logger = slog.New(slog.DiscardHandler)
			restarted, err := NewNode(rcfg)
			if err != nil {
				t.Fatal(err)
			}
			if s := restarted.Status(); s.Term != got.CurrentTerm || s.VotedFor != got.VotedFor {
				t.Errorf("restarted node has (term, votedFor) = (%d, %q), want %+v", s.Term, s.VotedFor, got)
			}
			if r := restarted.HandleRequestVote(RequestVoteArgs{Term: got.CurrentTerm, CandidateID: "n4"}); r.VoteGranted {
				t.Errorf("restarted node voted for n4 in term %d, which it had voted in", got.CurrentTerm)
			}

			// Once the disk works again the same request succeeds.
			tt.heal(p)
			if r := n.HandleRequestVote(args); !r.VoteGranted {
				t.Errorf("retry after recovering: %+v, want the vote granted", r)
			}
			if got, err := NewFilePersister(path).LoadState(); err != nil || got != next {
				t.Errorf("after the retry LoadState = (%+v, %v), want %+v", got, err, next)
			}
		})
	}
}

func containsState(list []PersistentState, s PersistentState) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
