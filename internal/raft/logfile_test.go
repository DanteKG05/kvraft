package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"strings"
	"testing"
)

// Tests of the log file (DECISIONS.md D017): the format, what a crash can
// leave behind, what damage looks like, and the failure of a write.

func logPathOf(p *FilePersister) string { return p.path + ".log" }

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustAppend(t *testing.T, p Persister, from int, entries ...LogEntry) {
	t.Helper()
	if err := p.AppendEntries(from, entries); err != nil {
		t.Fatalf("AppendEntries(%d, %s): %v", from, formatLog(entries), err)
	}
}

// TestLogRecordLayout pins the bytes of a record, so a change to the format
// is a deliberate act (and a version bump), as for the state record.
func TestLogRecordLayout(t *testing.T) {
	got, err := encodeLogRecord(3, []LogEntry{{Term: 2, Command: []byte("ab")}, {Term: 5}})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte{
		0, 0, 0, 0, 0, 0, 0, 3, // from
		0, 0, 0, 2, // count
		0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3, 'a', 'b', // term 2, command "ab" (size = len+1)
		0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, // term 5, nil command
	}
	want := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	want = binary.BigEndian.AppendUint32(want, crc32.ChecksumIEEE(want))
	want = append(want, payload...)
	want = binary.BigEndian.AppendUint32(want, crc32.ChecksumIEEE(append(want[:4:4], payload...)))
	if !bytes.Equal(got, want) {
		t.Errorf("record = % x\nwant     % x", got, want)
	}
}

func TestEncodeLogRecordRefusals(t *testing.T) {
	tests := []struct {
		name    string
		from    int
		entries []LogEntry
	}{
		{"index 0", 0, []LogEntry{entry(1, "a")}},
		{"negative index", -3, nil},
		{"negative term", 1, []LogEntry{entry(-1, "a")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if b, err := encodeLogRecord(tt.from, tt.entries); err == nil {
				t.Errorf("encodeLogRecord = %x, want an error", b)
			}
		})
	}
}

// TestFilePersisterLogRoundTrip: what a new FilePersister on the same path
// loads is what the old one stored, truncations included, and nil and empty
// commands stay different (a leader's no-op, §8 and D018, is stored as nil;
// every reader tests len, so the difference never matters to the node).
func TestFilePersisterLogRoundTrip(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	big := bytes.Repeat([]byte{0xAB, 0}, 100_000)
	mustAppend(t, p, 1, entry(1, "a"), LogEntry{Term: 1}, LogEntry{Term: 2, Command: []byte{}}, LogEntry{Term: 2, Command: big})
	mustAppend(t, p, 3, entry(3, "c"))        // conflict at 3, drops the rest
	mustAppend(t, p, 4, entry(3, "\x00\xff")) // append
	mustAppend(t, p, 5)                       // nothing to do: not a record
	mustAppend(t, p, 4, entry(4, "d"))        // replace the last

	want := []LogEntry{entry(1, "a"), {Term: 1}, entry(3, "c"), entry(4, "d")}
	got := storedLog(t, NewFilePersister(path))
	if !sameEntries(got, want) {
		t.Fatalf("reloaded log = %s, want %s", formatLog(got), formatLog(want))
	}
	if got[1].Command != nil {
		t.Errorf("nil command came back as %#v", got[1].Command)
	}

	q := NewFilePersister(path)
	mustAppend(t, q, 2, LogEntry{Term: 5, Command: []byte{}})
	got = storedLog(t, NewFilePersister(path))
	if len(got) != 2 || got[1].Command == nil || len(got[1].Command) != 0 {
		t.Errorf("empty command came back as %#v in %s", got[1].Command, formatLog(got))
	}
}

// TestFilePersisterNoRecordForNoOp: validation failures and a call that
// changes nothing do not create or grow the file.
func TestFilePersisterNoRecordForNoOp(t *testing.T) {
	p := NewFilePersister(statePath(t))
	for _, c := range []struct {
		from    int
		entries []LogEntry
	}{{1, nil}, {0, []LogEntry{entry(1, "a")}}, {2, []LogEntry{entry(1, "a")}}} {
		_ = p.AppendEntries(c.from, c.entries)
	}
	if _, err := os.Stat(logPathOf(p)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("log file exists after calls that store nothing: %v", err)
	}
	mustAppend(t, p, 1, entry(1, "a"))
	size := len(readFile(t, logPathOf(p)))
	mustAppend(t, p, 2)
	if got := len(readFile(t, logPathOf(p))); got != size {
		t.Errorf("file grew from %d to %d bytes for a call that changes nothing", size, got)
	}
}

// logWithTwoRecords stores two records and returns the persister's path,
// the file's bytes, and the offset where the second record starts.
func logWithTwoRecords(t *testing.T) (path string, data []byte, secondAt int) {
	t.Helper()
	path = statePath(t)
	p := NewFilePersister(path)
	mustAppend(t, p, 1, entry(1, "alpha"), entry(1, "beta"))
	secondAt = len(readFile(t, logPathOf(p)))
	mustAppend(t, p, 3, entry(2, "gamma"))
	return path, readFile(t, logPathOf(p)), secondAt
}

// TestFilePersisterTornLastRecord: whatever prefix of the last record a
// crash leaves, loading returns the log before it, and the next append
// repairs the file instead of writing after the garbage.
func TestFilePersisterTornLastRecord(t *testing.T) {
	_, data, secondAt := logWithTwoRecords(t)
	before := []LogEntry{entry(1, "alpha"), entry(1, "beta")}
	for cut := secondAt; cut < len(data); cut++ {
		path := statePath(t)
		if err := os.WriteFile(path+".log", data[:cut], 0o600); err != nil {
			t.Fatal(err)
		}
		p := NewFilePersister(path)
		if got := storedLog(t, p); !sameEntries(got, before) {
			t.Fatalf("cut at %d of %d: log = %s, want %s", cut, len(data), formatLog(got), formatLog(before))
		}
		if got := len(readFile(t, path+".log")); got != cut {
			t.Fatalf("cut at %d: LoadLog changed the file to %d bytes", cut, got)
		}
		mustAppend(t, p, 3, entry(3, "delta"))
		want := append(append([]LogEntry{}, before...), entry(3, "delta"))
		if got := storedLog(t, NewFilePersister(path)); !sameEntries(got, want) {
			t.Fatalf("cut at %d: log after the repairing append = %s, want %s", cut, formatLog(got), formatLog(want))
		}
	}
}

// TestFilePersisterBadLastRecordIsDropped: a last record that is complete
// but fails its checksum (the file was extended, the data never written) is
// an unfinished write too.
func TestFilePersisterBadLastRecordIsDropped(t *testing.T) {
	_, data, secondAt := logWithTwoRecords(t)
	for i := secondAt + recordPrefixSize; i < len(data); i++ { // payload and checksum
		path := statePath(t)
		flipped := bytes.Clone(data)
		flipped[i] ^= 0x01
		if err := os.WriteFile(path+".log", flipped, 0o600); err != nil {
			t.Fatal(err)
		}
		got := storedLog(t, NewFilePersister(path))
		if want := []LogEntry{entry(1, "alpha"), entry(1, "beta")}; !sameEntries(got, want) {
			t.Fatalf("flip at %d: log = %s, want %s", i, formatLog(got), formatLog(want))
		}
	}
}

// TestFilePersisterDamageIsAnError: a flipped bit anywhere before the last
// record, or in the length of the last one, is not a crash; loading fails
// and names the file, and an append does not write after it.
func TestFilePersisterDamageIsAnError(t *testing.T) {
	_, data, secondAt := logWithTwoRecords(t)
	positions := make([]int, 0, secondAt+recordPrefixSize)
	for i := 0; i < secondAt+recordPrefixSize; i++ {
		positions = append(positions, i)
	}
	for _, i := range positions {
		path := statePath(t)
		flipped := bytes.Clone(data)
		flipped[i] ^= 0x80
		if err := os.WriteFile(path+".log", flipped, 0o600); err != nil {
			t.Fatal(err)
		}
		p := NewFilePersister(path)
		_, err := p.LoadLog()
		if !errors.Is(err, errCorruptLog) || !strings.Contains(err.Error(), path+".log") {
			t.Fatalf("flip at %d: LoadLog error = %v, want errCorruptLog naming %s", i, err, path+".log")
		}
		if err := p.AppendEntries(3, []LogEntry{entry(2, "x")}); !errors.Is(err, errCorruptLog) {
			t.Fatalf("flip at %d: AppendEntries error = %v, want errCorruptLog", i, err)
		}
		if got := readFile(t, path+".log"); !bytes.Equal(got, flipped) {
			t.Fatalf("flip at %d: the damaged file was modified", i)
		}
	}
}

// TestFilePersisterReplayRejectsGap: a record that starts beyond the end of
// the log is damage that the checksums cannot see, e.g. a lost record.
func TestFilePersisterReplayRejectsGap(t *testing.T) {
	path := statePath(t)
	rec, err := encodeLogRecord(3, []LogEntry{entry(1, "a")})
	if err != nil {
		t.Fatal(err)
	}
	data := append([]byte(logMagic+"\x01"), rec...)
	if err := os.WriteFile(path+".log", data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFilePersister(path).LoadLog(); !errors.Is(err, errCorruptLog) {
		t.Errorf("LoadLog error = %v, want errCorruptLog", err)
	}
}

func TestFilePersisterBadHeader(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{"empty file", "", false},
		{"header cut short", "KVR", false},
		{"header only", "KVRL\x01", false},
		{"wrong magic", "XVRL\x01", true},
		{"wrong magic, short", "XV", true},
		{"wrong version", "KVRL\x03", true},
		{"compacted header cut short", "KVRL\x02", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := statePath(t)
			if err := os.WriteFile(path+".log", []byte(tt.data), 0o600); err != nil {
				t.Fatal(err)
			}
			p := NewFilePersister(path)
			got, err := p.LoadLog()
			if (err != nil) != tt.wantErr || (err != nil && !errors.Is(err, errCorruptLog)) || len(got) != 0 {
				t.Fatalf("LoadLog = (%s, %v), wantErr %v", formatLog(got), err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			// A header the crash cut short is rewritten by the first append.
			mustAppend(t, p, 1, entry(1, "a"))
			if got := storedLog(t, NewFilePersister(path)); !sameEntries(got, []LogEntry{entry(1, "a")}) {
				t.Errorf("log after the first append = %s", formatLog(got))
			}
		})
	}
}

// failingFile wraps the log file and fails the operations it is told to.
type failingFile struct {
	logFile
	failWrite, failSync, failTruncate bool
}

func (f *failingFile) WriteAt(b []byte, off int64) (int, error) {
	if f.failWrite {
		// A write that got part of the way, as a full disk does.
		n, _ := f.logFile.WriteAt(b[:len(b)/2], off)
		return n, errors.New("disk full")
	}
	return f.logFile.WriteAt(b, off)
}

func (f *failingFile) Sync() error {
	if f.failSync {
		f.failSync = false // once: the rollback syncs too
		return errors.New("fsync failed")
	}
	return f.logFile.Sync()
}

func (f *failingFile) Truncate(size int64) error {
	if f.failTruncate {
		return errors.New("truncate failed")
	}
	return f.logFile.Truncate(size)
}

// TestFilePersisterFailedWriteLeavesLog: a write or fsync that fails leaves
// the stored log as it was, on disk and for the next call, which succeeds.
func TestFilePersisterFailedWriteLeavesLog(t *testing.T) {
	for _, mode := range []string{"write", "sync"} {
		t.Run(mode, func(t *testing.T) {
			path := statePath(t)
			p := NewFilePersister(path)
			mustAppend(t, p, 1, entry(1, "a"), entry(1, "b"))
			ff := &failingFile{logFile: p.logF, failWrite: mode == "write", failSync: mode == "sync"}
			p.logF = ff
			before := readFile(t, path+".log")

			if err := p.AppendEntries(2, []LogEntry{entry(2, "x"), entry(2, "y")}); err == nil {
				t.Fatal("AppendEntries succeeded although the disk failed")
			}
			want := []LogEntry{entry(1, "a"), entry(1, "b")}
			if got := storedLog(t, p); !sameEntries(got, want) {
				t.Errorf("log after the failure = %s, want %s", formatLog(got), formatLog(want))
			}
			if got := readFile(t, path+".log"); !bytes.Equal(got, before) {
				t.Errorf("file after the failure has %d bytes, want the %d it had", len(got), len(before))
			}

			ff.failWrite, ff.failSync = false, false
			mustAppend(t, p, 3, entry(2, "z"))
			want = append(want, entry(2, "z"))
			if got := storedLog(t, NewFilePersister(path)); !sameEntries(got, want) {
				t.Errorf("log after recovering = %s, want %s", formatLog(got), formatLog(want))
			}
		})
	}
}

// TestFilePersisterBrokenLogFailsClosed: if the file cannot be cut back after
// a failed write, its contents are unknown and the persister refuses to
// store anything more.
func TestFilePersisterBrokenLogFailsClosed(t *testing.T) {
	p := NewFilePersister(statePath(t))
	mustAppend(t, p, 1, entry(1, "a"))
	p.logF = &failingFile{logFile: p.logF, failWrite: true, failTruncate: true}
	if err := p.AppendEntries(2, []LogEntry{entry(1, "b")}); err == nil {
		t.Fatal("AppendEntries succeeded although the disk failed")
	}
	p.logF = p.logF.(*failingFile).logFile // the disk is back, but the file's state is not known
	if err := p.AppendEntries(2, []LogEntry{entry(1, "c")}); err == nil || !strings.Contains(err.Error(), "unknown state") {
		t.Errorf("AppendEntries after a failed rollback: error = %v, want one saying the file is in an unknown state", err)
	}
}

// TestFilePersisterLogInMissingDirectory: no directory, no log, and an
// error instead of a node that believes its entries are stored.
func TestFilePersisterLogInMissingDirectory(t *testing.T) {
	p := NewFilePersister(statePath(t) + "/no-such-dir/state")
	if err := p.AppendEntries(1, []LogEntry{entry(1, "a")}); err == nil {
		t.Error("AppendEntries succeeded in a directory that does not exist")
	}
}

// TestFilePersisterRestartKeepsLog is TestRestartKeepsLog over files: the
// second node gets a new FilePersister on the same path, as a restarted
// process would. It includes a conflict that replaced a suffix.
func TestFilePersisterRestartKeepsLog(t *testing.T) {
	path := statePath(t)
	before, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatal(err)
	}
	first := AppendEntriesArgs{Term: 2, LeaderID: "n2", Entries: []LogEntry{entry(1, "a"), entry(1, "b"), entry(2, "c")}, LeaderCommit: 2}
	if r := before.HandleAppendEntries(first); !r.Success {
		t.Fatalf("first AppendEntries refused: %+v", r)
	}
	second := AppendEntriesArgs{Term: 3, LeaderID: "n3", PrevLogIndex: 2, PrevLogTerm: 1, Entries: []LogEntry{entry(3, "d"), entry(3, "e")}}
	if r := before.HandleAppendEntries(second); !r.Success {
		t.Fatalf("second AppendEntries refused: %+v", r)
	}
	checkStoredEqualsLog(t, before)

	after, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatal(err)
	}
	want := []LogEntry{entry(1, "a"), entry(1, "b"), entry(3, "d"), entry(3, "e")}
	if got := after.Log(); !sameEntries(got, want) {
		t.Errorf("restarted log = %s, want %s", formatLog(got), formatLog(want))
	}
	if s := after.Status(); s.Term != 3 || s.LastLogIndex != 4 || s.LastLogTerm != 3 {
		t.Errorf("restarted Status = %+v, want term 3 and a log ending at index 4, term 3", s)
	}
	// The restarted node keeps writing to the same file.
	next := AppendEntriesArgs{Term: 3, LeaderID: "n3", PrevLogIndex: 4, PrevLogTerm: 3, Entries: []LogEntry{entry(3, "f")}}
	if r := after.HandleAppendEntries(next); !r.Success {
		t.Fatalf("AppendEntries after the restart refused: %+v", r)
	}
	checkStoredEqualsLog(t, after)
	third, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := third.Log(), append(want, entry(3, "f")); !sameEntries(got, want) {
		t.Errorf("log after the second restart = %s, want %s", formatLog(got), formatLog(want))
	}
}

// TestFilePersisterRestartedNodeDeniesVoteToShorterLog is the §5.4.1 reason
// for the file: the node's acknowledged entries survive the restart, so it
// does not vote for a candidate without them.
func TestFilePersisterRestartedNodeDeniesVoteToShorterLog(t *testing.T) {
	path := statePath(t)
	before, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatal(err)
	}
	args := AppendEntriesArgs{Term: 3, LeaderID: "n2", Entries: []LogEntry{entry(1, "a"), entry(2, "b"), entry(3, "c")}}
	if r := before.HandleAppendEntries(args); !r.Success {
		t.Fatalf("AppendEntries refused: %+v", r)
	}
	after, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatal(err)
	}
	if after.HandleRequestVote(RequestVoteArgs{Term: 4, CandidateID: "n3", LastLogIndex: 2, LastLogTerm: 3}).VoteGranted {
		t.Error("restarted node voted for a candidate whose log lacks entries it acknowledged")
	}
}

// TestNewNodeRefusesDamagedLogFile: a flipped byte before the last record
// makes NewNode fail, naming the file, instead of starting with a log that
// has lost entries; a torn last record does not.
func TestNewNodeRefusesDamagedLogFile(t *testing.T) {
	path := statePath(t)
	n, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatal(err)
	}
	for i, args := range []AppendEntriesArgs{
		{Term: 1, LeaderID: "n2", Entries: []LogEntry{entry(1, "a"), entry(1, "b")}},
		{Term: 1, LeaderID: "n2", PrevLogIndex: 2, PrevLogTerm: 1, Entries: []LogEntry{entry(1, "c")}},
	} {
		if r := n.HandleAppendEntries(args); !r.Success {
			t.Fatalf("AppendEntries %d refused: %+v", i, r)
		}
	}
	good := readFile(t, path+".log")

	// Torn last record: the node starts, with the first two entries.
	if err := os.WriteFile(path+".log", good[:len(good)-3], 0o600); err != nil {
		t.Fatal(err)
	}
	torn, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatalf("NewNode over a torn last record: %v", err)
	}
	if got, want := torn.Log(), []LogEntry{entry(1, "a"), entry(1, "b")}; !sameEntries(got, want) {
		t.Errorf("log over a torn last record = %s, want %s", formatLog(got), formatLog(want))
	}

	// A flipped byte in the first record.
	bad := bytes.Clone(good)
	bad[logHeaderSize+recordPrefixSize+2] ^= 0xFF
	if err := os.WriteFile(path+".log", bad, 0o600); err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(restartCfg(NewFilePersister(path)))
	if err == nil || node != nil || !errors.Is(err, errCorruptLog) || !strings.Contains(err.Error(), path+".log") {
		t.Errorf("NewNode = (%v, %v), want nil node and an error wrapping errCorruptLog that names the file", node, err)
	}
}

// TestLeaderOverFilePersisterStoresProposals: with a log file, a leader takes
// proposals, and a restarted node has them.
func TestLeaderOverFilePersisterStoresProposals(t *testing.T) {
	path := statePath(t)
	n, clock := newTimedNode(t, nil, &scriptedTransport{vote: grantAll}, NewFilePersister(path))
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader {
		t.Fatalf("Status = %+v, want leader", s)
	}
	idx, term, ok := n.Propose([]byte("x"))
	if !ok || idx != 2 {
		t.Fatalf("Propose = (%d, %d, %v), want index 2 (after the no-op) and ok", idx, term, ok)
	}
	restarted, err := NewNode(restartCfg(NewFilePersister(path)))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := restarted.Log(), []LogEntry{{Term: term}, {Term: term, Command: []byte("x")}}; !sameEntries(got, want) {
		t.Errorf("restarted log = %s, want %s", formatLog(got), formatLog(want))
	}
}

// TestFilePersisterZeroTail: a tail of zeros after the last good record is
// damage when it is long enough to be a record's length and checksum, and a
// torn record when it is shorter (D017).
func TestFilePersisterZeroTail(t *testing.T) {
	_, data, _ := logWithTwoRecords(t)
	want := []LogEntry{entry(1, "alpha"), entry(1, "beta"), entry(2, "gamma")}
	for _, tt := range []struct {
		zeros   int
		wantErr bool
	}{{1, false}, {recordPrefixSize - 1, false}, {recordPrefixSize, true}, {16, true}} {
		path := statePath(t)
		if err := os.WriteFile(path+".log", append(bytes.Clone(data), make([]byte, tt.zeros)...), 0o600); err != nil {
			t.Fatal(err)
		}
		p := NewFilePersister(path)
		got, err := p.LoadLog()
		if tt.wantErr {
			if !errors.Is(err, errCorruptLog) || !strings.Contains(err.Error(), "valid records end at offset") {
				t.Errorf("%d zero bytes: LoadLog error = %v, want errCorruptLog saying where the valid records end", tt.zeros, err)
			}
			continue
		}
		if err != nil || !sameEntries(got, want) {
			t.Errorf("%d zero bytes: LoadLog = (%s, %v), want the full log", tt.zeros, formatLog(got), err)
		}
		mustAppend(t, p, 4, entry(2, "delta"))
		if got := storedLog(t, NewFilePersister(path)); !sameEntries(got, append(want, entry(2, "delta"))) {
			t.Errorf("%d zero bytes: log after an append = %s", tt.zeros, formatLog(got))
		}
	}
}

// TestFilePersisterTruncateOnlyRecordSurvivesRestart: a call with no entries
// that cuts the log back is a record of its own, and replay applies it.
func TestFilePersisterTruncateOnlyRecordSurvivesRestart(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	mustAppend(t, p, 1, entry(1, "a"), entry(1, "b"), entry(1, "c"))
	mustAppend(t, p, 2) // truncate-only
	if got, want := storedLog(t, NewFilePersister(path)), []LogEntry{entry(1, "a")}; !sameEntries(got, want) {
		t.Errorf("reloaded log = %s, want %s", formatLog(got), formatLog(want))
	}
	q := NewFilePersister(path)
	mustAppend(t, q, 2, entry(2, "x"))
	if got, want := storedLog(t, NewFilePersister(path)), []LogEntry{entry(1, "a"), entry(2, "x")}; !sameEntries(got, want) {
		t.Errorf("log after appending to the truncated log = %s, want %s", formatLog(got), formatLog(want))
	}
}

// TestFilePersisterClose: Close releases the file, is idempotent, and the
// persister goes on working afterwards.
func TestFilePersisterClose(t *testing.T) {
	path := statePath(t)
	p := NewFilePersister(path)
	if err := p.Close(); err != nil {
		t.Fatalf("Close before any write: %v", err)
	}
	mustAppend(t, p, 1, entry(1, "a"))
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	mustAppend(t, p, 2, entry(1, "b"))
	if got, want := storedLog(t, NewFilePersister(path)), []LogEntry{entry(1, "a"), entry(1, "b")}; !sameEntries(got, want) {
		t.Errorf("log = %s, want %s", formatLog(got), formatLog(want))
	}
}
