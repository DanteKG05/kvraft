package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"slices"
	"strings"
	"testing"
)

// Tests of log compaction in the Persisters (DECISIONS.md D026, D028): what
// CompactLog and InstallLogBase keep, how the log behaves after them, and the
// file FilePersister writes for it.

func mustCompact(t *testing.T, p Persister, index int) {
	t.Helper()
	if err := p.CompactLog(index); err != nil {
		t.Fatalf("CompactLog(%d): %v", index, err)
	}
}

// checkLog fails the test unless p holds exactly want after the base
// (base, term).
func checkLog(t *testing.T, p Persister, base, term int, want ...LogEntry) {
	t.Helper()
	gotBase, gotTerm, err := p.LoadLogBase()
	if err != nil {
		t.Fatalf("LoadLogBase: %v", err)
	}
	if gotBase != base || gotTerm != term {
		t.Errorf("log base = (index %d, term %d), want (index %d, term %d)", gotBase, gotTerm, base, term)
	}
	if got := storedLog(t, p); !sameEntries(got, want) {
		t.Errorf("stored log = %s, want %s", formatLog(got), formatLog(want))
	}
}

// TestPersisterCompactLog walks one log through compactions and the writes
// that follow them, on both Persisters.
func TestPersisterCompactLog(t *testing.T) {
	for _, impl := range persisterImplementations {
		t.Run(impl.name, func(t *testing.T) {
			p := impl.new(t)
			checkLog(t, p, 0, 0)
			mustCompact(t, p, 0) // nothing to discard
			if err := p.CompactLog(1); err == nil {
				t.Error("CompactLog(1) of an empty log succeeded")
			}

			a, b, c, d := entry(1, "a"), entry(2, "b"), LogEntry{Term: 2}, entry(3, "d")
			mustAppend(t, p, 1, a, b, c, d)
			for _, index := range []int{-1, 5} {
				if err := p.CompactLog(index); err == nil {
					t.Errorf("CompactLog(%d) of a log of 4 entries succeeded", index)
				}
			}
			checkLog(t, p, 0, 0, a, b, c, d)

			mustCompact(t, p, 2)
			checkLog(t, p, 2, 2, c, d)
			mustCompact(t, p, 2) // again
			mustCompact(t, p, 1) // already discarded
			checkLog(t, p, 2, 2, c, d)

			// Nothing may be stored at or before the base, nor leave a gap.
			for _, from := range []int{1, 2, 6} {
				if err := p.AppendEntries(from, []LogEntry{entry(9, "no")}); err == nil {
					t.Errorf("AppendEntries(%d) succeeded on a log of entries 3 and 4", from)
				}
			}
			checkLog(t, p, 2, 2, c, d)

			e := entry(3, "e")
			mustAppend(t, p, 5, e)
			checkLog(t, p, 2, 2, c, d, e)
			x := entry(4, "x")
			mustAppend(t, p, 4, x) // replaces d and e
			checkLog(t, p, 2, 2, c, x)
			mustAppend(t, p, 3, d) // replaces everything after the base
			checkLog(t, p, 2, 2, d)

			// A log with nothing after the base keeps the base.
			mustCompact(t, p, 3)
			checkLog(t, p, 3, 3)
			mustAppend(t, p, 4) // nothing to delete or add
			if err := p.AppendEntries(5, []LogEntry{x}); err == nil {
				t.Error("AppendEntries(5) succeeded, leaving index 4 empty")
			}
			mustAppend(t, p, 4, x)
			checkLog(t, p, 3, 3, x)
			if err := p.CompactLog(5); err == nil {
				t.Error("CompactLog(5) succeeded on a log that ends at index 4")
			}
		})
	}
}

// TestPersisterInstallLogBase checks what InstallLogBase keeps of a log, on
// both Persisters and as a restarted process reads it.
func TestPersisterInstallLogBase(t *testing.T) {
	a, b, c, d := entry(1, "a"), entry(2, "b"), entry(2, "c"), entry(3, "d")
	// Each case starts from entries a to d, indices 1 to 4, compacted to
	// compact.
	tests := []struct {
		name           string
		compact        int
		index, term    int
		base, baseTerm int
		want           []LogEntry
		fails          bool
	}{
		{name: "entry with the term keeps what follows", index: 2, term: 2, base: 2, baseTerm: 2, want: []LogEntry{c, d}},
		{name: "last entry", index: 4, term: 3, base: 4, baseTerm: 3},
		{name: "other term discards what follows too", index: 2, term: 3, base: 2, baseTerm: 3},
		{name: "lower term discards what follows too", index: 4, term: 2, base: 4, baseTerm: 2},
		{name: "past the end", index: 5, term: 3, base: 5, baseTerm: 3},
		{name: "far past the end", index: 90, term: 7, base: 90, baseTerm: 7},
		{name: "past the end with a term below the last entry's", index: 9, term: 2, base: 9, baseTerm: 2},
		{name: "compacted log, entry with the term", compact: 2, index: 3, term: 2, base: 3, baseTerm: 2, want: []LogEntry{d}},
		{name: "compacted log, past the end", compact: 2, index: 6, term: 4, base: 6, baseTerm: 4},
		{name: "the base itself", compact: 2, index: 2, term: 2, base: 2, baseTerm: 2, want: []LogEntry{c, d}},
		{name: "below the base", compact: 2, index: 1, term: 1, base: 2, baseTerm: 2, want: []LogEntry{c, d}},
		{name: "other term at the base", compact: 2, index: 2, term: 3, base: 2, baseTerm: 2, want: []LogEntry{c, d}, fails: true},
		{name: "term below the base's after it", compact: 2, index: 3, term: 1, base: 2, baseTerm: 2, want: []LogEntry{c, d}, fails: true},
		{name: "index 0", index: 0, term: 1, want: []LogEntry{a, b, c, d}, fails: true},
		{name: "term 0", index: 5, term: 0, want: []LogEntry{a, b, c, d}, fails: true},
	}
	for _, pt := range snapshotPersisters {
		for _, tt := range tests {
			t.Run(pt.name+"/"+tt.name, func(t *testing.T) {
				p, reopen := pt.new(t)
				mustAppend(t, p, 1, a, b, c, d)
				mustCompact(t, p, tt.compact)

				if err := p.InstallLogBase(tt.index, tt.term); (err != nil) != tt.fails {
					t.Fatalf("InstallLogBase(%d, %d) = %v, want failure %t", tt.index, tt.term, err, tt.fails)
				}
				checkLog(t, p, tt.base, tt.baseTerm, tt.want...)

				// The log goes on from where it now ends.
				next := entry(8, "next")
				end := tt.base + len(tt.want)
				if err := p.AppendEntries(end+2, []LogEntry{next}); err == nil {
					t.Errorf("AppendEntries(%d) succeeded, leaving a gap", end+2)
				}
				mustAppend(t, p, end+1, next)
				checkLog(t, reopen(), tt.base, tt.baseTerm, append(slices.Clone(tt.want), next)...)
			})
		}
		t.Run(pt.name+"/empty log", func(t *testing.T) {
			p, reopen := pt.new(t)
			if err := p.InstallLogBase(5, 2); err != nil {
				t.Fatal(err)
			}
			checkLog(t, reopen(), 5, 2)
			mustAppend(t, p, 6, a)
			checkLog(t, reopen(), 5, 2, a)
		})
	}
}

// TestFilePersisterFailedInstall: a failure before the rename leaves the log
// as it was, and one after it, when the rename may not be durable, stops all
// further writes.
func TestFilePersisterFailedInstall(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	a, b, c := entry(1, "a"), entry(1, "b"), entry(2, "c")
	mustAppend(t, p, 1, a, b)

	// A directory where the temporary file goes cannot be opened for writing.
	if err := os.Mkdir(path+".log.tmp", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := p.InstallLogBase(5, 2); err == nil {
		t.Fatal("InstallLogBase succeeded without a temporary file")
	}
	checkLog(t, NewFilePersister(path), 0, 0, a, b)
	mustAppend(t, p, 3, c)
	checkLog(t, NewFilePersister(path), 0, 0, a, b, c)
	if err := os.Remove(path + ".log.tmp"); err != nil {
		t.Fatal(err)
	}

	failure := errors.New("fsync failed")
	p.syncDir = func(string) error { return failure }
	if err := p.InstallLogBase(5, 2); !errors.Is(err, errRenameNotSynced) || !errors.Is(err, failure) {
		t.Fatalf("InstallLogBase error = %v, want errRenameNotSynced wrapping the fsync error", err)
	}
	p.syncDir = syncDir
	for what, err := range map[string]error{
		"AppendEntries":  p.AppendEntries(6, []LogEntry{c}),
		"CompactLog":     p.CompactLog(5),
		"InstallLogBase": p.InstallLogBase(9, 2),
	} {
		if !errors.Is(err, failure) {
			t.Errorf("%s after the failure = %v, want the failure", what, err)
		}
	}
	// A restart reads whichever file is there, here the new one.
	checkLog(t, NewFilePersister(path), 5, 2)
}

// TestCompactedLogLayout pins the bytes of a compacted log file.
func TestCompactedLogLayout(t *testing.T) {
	kept := []LogEntry{entry(5, "z")}
	got, err := encodeCompactedLog(3, 2, kept)
	if err != nil {
		t.Fatal(err)
	}
	record, err := encodeLogRecord(4, kept)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{
		'K', 'V', 'R', 'L', 2,
		0, 0, 0, 0, 0, 0, 0, 3, // base
		0, 0, 0, 0, 0, 0, 0, 2, // term of the entry at base
	}
	want = binary.BigEndian.AppendUint32(want, crc32.ChecksumIEEE(want))
	want = append(want, record...)
	if !bytes.Equal(got, want) {
		t.Errorf("file = % x\nwant   % x", got, want)
	}

	path := statePath(t)
	p := NewFilePersister(path)
	mustAppend(t, p, 1, entry(1, "a"), entry(1, "b"), entry(2, "c"), entry(5, "z"))
	mustCompact(t, p, 3)
	if got := readFile(t, path+".log"); !bytes.Equal(got, want) {
		t.Errorf("file after CompactLog = % x\nwant                 % x", got, want)
	}
}

// TestFilePersisterReopensCompactedLog: a new persister over the same files,
// as a restarted process makes one, sees the base and the entries, including
// those appended after the compaction, and can write and compact further
// without having loaded the log first.
func TestFilePersisterReopensCompactedLog(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	a, b, c, d := entry(1, "a"), entry(1, "b"), entry(2, "c"), entry(2, "d")
	mustAppend(t, p, 1, a, b, c)
	mustCompact(t, p, 2)
	mustAppend(t, p, 4, d) // must reach the new file, not the replaced one
	checkLog(t, NewFilePersister(path), 2, 1, c, d)

	q := NewFilePersister(path)
	mustAppend(t, q, 5, a)
	checkLog(t, NewFilePersister(path), 2, 1, c, d, a)

	r := NewFilePersister(path)
	mustCompact(t, r, 4)
	checkLog(t, NewFilePersister(path), 4, 2, a)

	info, err := os.Stat(path + ".log")
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("mode of the compacted log = %o, want 600", got)
	}
}

// TestFilePersisterCompactedLogDamage: what a compaction wrote was synced
// before it was put in place, so a changed or missing byte there is damage
// and never an unfinished write, even in the last record. Cutting such a file
// back cannot repair it, so the error must not suggest that.
func TestFilePersisterCompactedLogDamage(t *testing.T) {
	check := func(t *testing.T, what string, data []byte) {
		t.Helper()
		path := statePath(t)
		if err := os.WriteFile(path+".log", data, 0o600); err != nil {
			t.Fatal(err)
		}
		p := NewFilePersister(path)
		_, err := p.LoadLog()
		if !errors.Is(err, errCorruptLog) || !strings.Contains(err.Error(), path+".log") {
			t.Errorf("%s: LoadLog error = %v, want errCorruptLog naming the file", what, err)
		} else if strings.Contains(err.Error(), "by hand") {
			t.Errorf("%s: LoadLog error = %v, which advises cutting a file that cannot be cut", what, err)
		}
		if err := p.AppendEntries(10, []LogEntry{entry(3, "x")}); !errors.Is(err, errCorruptLog) {
			t.Errorf("%s: AppendEntries error = %v, want errCorruptLog", what, err)
		}
		if err := p.CompactLog(8); !errors.Is(err, errCorruptLog) {
			t.Errorf("%s: CompactLog error = %v, want errCorruptLog", what, err)
		}
		if got := readFile(t, path+".log"); !bytes.Equal(got, data) {
			t.Errorf("%s: the damaged file was modified", what)
		}
	}
	for _, kept := range [][]LogEntry{{entry(2, "h"), entry(3, "i")}, nil} {
		good, err := encodeCompactedLog(7, 2, kept)
		if err != nil {
			t.Fatal(err)
		}
		for i := range good {
			flipped := bytes.Clone(good)
			flipped[i] ^= 0x80
			check(t, "flip", flipped)
			if t.Failed() {
				t.Fatalf("%d entries kept: first failure at byte %d", len(kept), i)
			}
		}
		// Below logHeaderSize bytes a cut file cannot be told from a new one
		// whose header a crash interrupted (D017).
		for n := logHeaderSize; n < len(good); n++ {
			check(t, "cut", good[:n])
			if t.Failed() {
				t.Fatalf("%d entries kept: first failure when cut to %d bytes", len(kept), n)
			}
		}
	}
}

// TestFilePersisterDamagedAppendAfterCompaction: a record appended after a
// compaction is damaged and repaired like any record, so the error still says
// where the file can be cut back to.
func TestFilePersisterDamagedAppendAfterCompaction(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	mustAppend(t, p, 1, entry(1, "a"), entry(1, "b"))
	mustCompact(t, p, 1)
	written := len(readFile(t, path+".log"))
	mustAppend(t, p, 3, entry(2, "c"))
	data := readFile(t, path+".log")
	data[written] ^= 0x80 // the appended record's length
	if err := os.WriteFile(path+".log", data, 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := NewFilePersister(path).LoadLog()
	advice := fmt.Sprintf("valid records end at offset %d, and the file can be cut back", written)
	if !errors.Is(err, errCorruptLog) || !strings.Contains(err.Error(), advice) {
		t.Fatalf("LoadLog error = %v, want errCorruptLog saying %q", err, advice)
	}
	if err := os.WriteFile(path+".log", data[:written], 0o600); err != nil {
		t.Fatal(err)
	}
	checkLog(t, NewFilePersister(path), 1, 1, entry(1, "b"))
}

// TestFilePersisterCompactsOverTornRecord: a crash can leave a torn record
// that is still there when the restarted process compacts, before it has
// appended anything. The compaction drops it.
func TestFilePersisterCompactsOverTornRecord(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	a, b, c := entry(1, "a"), entry(1, "b"), entry(2, "c")
	mustAppend(t, p, 1, a, b)
	mustAppend(t, p, 3, c)
	data := readFile(t, path+".log")
	if err := os.WriteFile(path+".log", data[:len(data)-3], 0o600); err != nil {
		t.Fatal(err)
	}

	q := NewFilePersister(path)
	mustCompact(t, q, 1)
	checkLog(t, NewFilePersister(path), 1, 1, b)
	mustAppend(t, q, 3, c)
	checkLog(t, NewFilePersister(path), 1, 1, b, c)
}

// TestFilePersisterCompactedLogRecordRange: records of a compacted log may
// only name indices after its base, without a gap.
func TestFilePersisterCompactedLogRecordRange(t *testing.T) {
	for _, from := range []int{3, 5} {
		data, err := encodeCompactedLog(3, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		record, err := encodeLogRecord(from, []LogEntry{entry(1, "a")})
		if err != nil {
			t.Fatal(err)
		}
		path := statePath(t)
		if err := os.WriteFile(path+".log", append(data, record...), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewFilePersister(path).LoadLog(); !errors.Is(err, errCorruptLog) {
			t.Errorf("record from index %d after base 3: LoadLog error = %v, want errCorruptLog", from, err)
		}
	}
}

// TestFilePersisterTornAppendAfterCompaction: a record appended to a
// compacted log can be cut short by a crash, and is then dropped as in any
// log, while what the compaction wrote stays.
func TestFilePersisterTornAppendAfterCompaction(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	a, b, c := entry(1, "a"), entry(1, "b"), entry(2, "c")
	mustAppend(t, p, 1, a, b)
	mustCompact(t, p, 1)
	written := len(readFile(t, path+".log"))
	mustAppend(t, p, 3, c)
	data := readFile(t, path+".log")

	for n := written; n < len(data); n++ {
		if err := os.WriteFile(path+".log", data[:n], 0o600); err != nil {
			t.Fatal(err)
		}
		q := NewFilePersister(path)
		checkLog(t, q, 1, 1, b)
		mustAppend(t, q, 3, c)
		checkLog(t, NewFilePersister(path), 1, 1, b, c)
		if t.Failed() {
			t.Fatalf("first failure with the file cut to %d bytes", n)
		}
	}
}

// TestFilePersisterFailedCompaction: a compaction that fails before the
// rename leaves the log as it was and the persister usable.
func TestFilePersisterFailedCompaction(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	a, b, c := entry(1, "a"), entry(1, "b"), entry(2, "c")
	mustAppend(t, p, 1, a, b)
	before := readFile(t, path+".log")

	// A directory where the temporary file goes cannot be opened for writing.
	if err := os.Mkdir(path+".log.tmp", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := p.CompactLog(1); err == nil {
		t.Fatal("CompactLog succeeded without a temporary file")
	}
	if got := readFile(t, path+".log"); !bytes.Equal(got, before) {
		t.Errorf("the log file changed in a failed compaction")
	}
	checkLog(t, p, 0, 0, a, b)
	mustAppend(t, p, 3, c)
	checkLog(t, NewFilePersister(path), 0, 0, a, b, c)

	// What a crash during a compaction leaves is ignored, then overwritten.
	if err := os.Remove(path + ".log.tmp"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".log.tmp", []byte("half a log"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkLog(t, NewFilePersister(path), 0, 0, a, b, c)
	mustCompact(t, p, 1)
	checkLog(t, NewFilePersister(path), 1, 1, b, c)
	if _, err := os.Stat(path + ".log.tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temporary file after a compaction: Stat error = %v, want it gone", err)
	}
}

// TestFilePersisterUnsyncedCompaction: if the directory fsync after the
// rename fails, a crash could bring the old file back, so nothing more may be
// appended to the new one.
func TestFilePersisterUnsyncedCompaction(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	a, b := entry(1, "a"), entry(1, "b")
	mustAppend(t, p, 1, a, b)
	failure := errors.New("fsync failed")
	p.syncDir = func(string) error { return failure }

	err := p.CompactLog(1)
	if !errors.Is(err, errRenameNotSynced) || !errors.Is(err, failure) {
		t.Fatalf("CompactLog error = %v, want errRenameNotSynced wrapping the fsync error", err)
	}
	p.syncDir = syncDir // a later success must not make the persister trust the file again
	compacted := readFile(t, path+".log")
	if err := p.AppendEntries(3, []LogEntry{entry(1, "c")}); !errors.Is(err, failure) {
		t.Errorf("AppendEntries after the failure = %v, want the failure", err)
	}
	if err := p.CompactLog(2); !errors.Is(err, failure) {
		t.Errorf("CompactLog after the failure = %v, want the failure", err)
	}
	if got := readFile(t, path+".log"); !bytes.Equal(got, compacted) {
		t.Errorf("the log file changed after it was marked broken")
	}
	// A restart reads whichever file is there, here the compacted one.
	checkLog(t, NewFilePersister(path), 1, 1, b)
}

// TestNewNodeRefusesCompactedLog: until a node can restore a snapshot, one
// built over a compacted log would silently lack what the discarded entries
// did, so NewNode refuses it.
func TestNewNodeRefusesCompactedLog(t *testing.T) {
	for _, impl := range persisterImplementations {
		t.Run(impl.name, func(t *testing.T) {
			p := impl.new(t)
			if err := p.SaveState(PersistentState{CurrentTerm: 1}); err != nil {
				t.Fatal(err)
			}
			mustAppend(t, p, 1, entry(1, "a"), entry(1, "b"))
			mustCompact(t, p, 1)
			n, err := NewNode(restartCfg(p))
			if err == nil || n != nil || !strings.Contains(err.Error(), "starts after index 1") {
				t.Errorf("NewNode = (%v, %v), want nil node and an error saying where the log starts", n, err)
			}
		})
	}
}
