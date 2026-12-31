package raft_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Tests that kill a node in the middle of a write to its files and bring the
// cluster back over what is on disk (#62, DECISIONS.md D044).
//
// The other tests of crash recovery stop a node between two steps, so no write
// is ever cut short; logfile_test.go, persist_test.go and syncfail_test.go
// damage a file and load it in isolation, with no node and no cluster. These
// join the two: a node's process dies while it writes a record of its log file
// or of its state file, the others carry on without it, a new node starts over
// the files the dead process left, and the cluster has to keep Election Safety
// and State Machine Safety (settle checks both after every step) and agree on
// one log in the end.
//
// A process cannot be killed inside a Go test without a child process, and a
// child process would not run on the fake clock. Instead the node's
// FilePersister is given a file that stops at a chosen byte (killLogFile,
// killTempFile): the write that reaches the cut writes a prefix of its bytes,
// the node's process is "gone" from then on (it is unregistered from the
// network and every later call on its files fails, so that the persister cannot
// cut the file back as it does after an ordinary failed write, D017), and the
// test crashes the node and recovers it over the same files.

// killSeeds is how many seeds each kill test runs.
const killSeeds = 3

// longEntry is the command of the entry that a process dies in the write of. It
// is much longer than the commands that follow, so that the torn record it
// leaves is longer than the record a restarted node writes next: if that
// record were written after the torn bytes instead of over them, the rest of
// them would stay in the file as garbage behind a valid record.
var longEntry = strings.Repeat("x", 200)

// errKilled is what a killed process's files return.
var errKilled = errors.New("test: the process was killed in the middle of a write")

// killStorage is fileStorage that remembers each node's current FilePersister,
// so that a test can put a kill into it.
type killStorage struct {
	open persisterOpener

	mu      sync.Mutex
	current map[string]*raft.FilePersister
}

func newKillStorage(t *testing.T) *killStorage {
	return &killStorage{open: fileStorage(t), current: make(map[string]*raft.FilePersister)}
}

// opener is the persisterOpener to give the cluster.
func (s *killStorage) opener() persisterOpener {
	return func(id string) raft.Persister {
		p := s.open(id).(*raft.FilePersister)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.current[id] = p
		return p
	}
}

// persister returns the FilePersister that node id is using now.
func (s *killStorage) persister(id string) *raft.FilePersister {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current[id]
}

// kill is the death of node id's process in the middle of a write. cut
// decides how many of the n bytes of the write it dies in reach the file.
type kill struct {
	c    *cluster
	id   string
	path string // the node's state file
	cut  func(n int) int

	mu    sync.Mutex
	fired bool
	// size and kept are the length of the write the process died in and how
	// many of its bytes reached the file. A kill of the directory fsync has 0
	// for both.
	size, kept int
	// ownVote is true if the state written (or renamed into place, for a kill
	// of the directory fsync) when the process died records a vote for the
	// node itself, which makes it a candidate and not a voter.
	ownVote bool
	// tmpPath and tmpBytes are the temporary file of a state write cut short:
	// replaceFile removes it when the write fails, which a dead process does
	// not, so crash puts it back.
	tmpPath  string
	tmpBytes []byte
}

func (k *kill) dead() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.fired
}

// die records the death and takes the node off the network and out of the
// checks of settle, as the process being gone does. It runs on the node's own
// goroutine, inside the Persister call that the process dies in.
func (k *kill) die(size, kept int) {
	k.mu.Lock()
	k.fired, k.size, k.kept = true, size, kept
	k.mu.Unlock()
	k.c.killMu.Lock()
	k.c.killed[k.id] = true
	k.c.killMu.Unlock()
	k.c.net.Unregister(k.id)
}

// cutWrite performs the write that the process dies in: a prefix of b, as
// chosen by k.cut, through write. It returns what write returned and errKilled.
func (k *kill) cutWrite(b []byte, write func([]byte) (int, error)) (int, error) {
	kept := min(max(k.cut(len(b)), 0), len(b))
	n := 0
	if kept > 0 {
		var err error
		if n, err = write(b[:kept]); err != nil {
			return n, err
		}
	}
	k.die(len(b), kept)
	return n, errKilled
}

// killLogFile is the log file of a node whose process dies in the next
// write to it.
type killLogFile struct {
	raft.LogFile
	k *kill
}

func (f killLogFile) WriteAt(b []byte, off int64) (int, error) {
	if f.k.dead() {
		return 0, errKilled
	}
	return f.k.cutWrite(b, func(prefix []byte) (int, error) { return f.LogFile.WriteAt(prefix, off) })
}

func (f killLogFile) Truncate(size int64) error {
	if f.k.dead() {
		return errKilled
	}
	return f.LogFile.Truncate(size)
}

func (f killLogFile) Sync() error {
	if f.k.dead() {
		return errKilled
	}
	return f.LogFile.Sync()
}

// killTempFile is the temporary file of a node whose process dies in the next
// write to it.
type killTempFile struct {
	raft.TempFile
	k *kill
}

func (f killTempFile) Write(b []byte) (int, error) {
	if f.k.dead() {
		return 0, errKilled
	}
	f.k.setOwnVote(b)
	n, err := f.k.cutWrite(b, f.TempFile.Write)
	f.k.mu.Lock()
	f.k.tmpBytes = bytes.Clone(b[:f.k.kept])
	f.k.mu.Unlock()
	return n, err
}

func (f killTempFile) Sync() error {
	if f.k.dead() {
		return errKilled
	}
	return f.TempFile.Sync()
}

// killLogWrite makes node id's process die in the next write to its log file,
// which must be open already (the node has stored an entry).
func (c *cluster) killLogWrite(s *killStorage, id string, cut func(n int) int) *kill {
	c.t.Helper()
	p := s.persister(id)
	k := &kill{c: c, id: id, path: p.Path(), cut: cut}
	if !p.WrapLogFile(func(f raft.LogFile) raft.LogFile { return killLogFile{f, k} }) {
		c.t.Fatalf("%s has not opened its log file", id)
	}
	return k
}

// killStage is where in a replacement of the state file the process dies.
type killStage int

const (
	// killWritingTemp: in the write to the temporary file. The file at the
	// state path is untouched.
	killWritingTemp killStage = iota
	// killAfterRename: in the fsync of the directory, after the rename. The
	// state path holds the new record, which the node never acted on.
	killAfterRename
)

// killStateWrite makes node id's process die in the next save of its state:
// in the write to the temporary file, or, with killAfterRename, in the fsync
// of the directory that follows the rename.
func (c *cluster) killStateWrite(s *killStorage, id string, stage killStage, cut func(n int) int) *kill {
	c.t.Helper()
	p := s.persister(id)
	k := &kill{c: c, id: id, path: p.Path(), cut: cut}
	p.SetOpenTemp(func(path string) (raft.TempFile, error) {
		if k.dead() {
			return nil, errKilled
		}
		f, err := raft.OpenTemp(path)
		if err != nil {
			return nil, err
		}
		k.mu.Lock()
		k.tmpPath = path
		k.mu.Unlock()
		if stage == killWritingTemp {
			f = killTempFile{f, k}
		}
		return f, nil
	})
	if stage == killAfterRename {
		p.SetSyncDir(func(string) error {
			if k.dead() {
				return errKilled
			}
			record, err := os.ReadFile(k.path)
			if err != nil {
				return err
			}
			k.setOwnVote(record)
			k.die(0, 0)
			return errKilled
		})
	}
	return k
}

// setOwnVote records whether the state record that is being saved is a vote
// for the node itself, by reading it back the way a new process would, so the
// test does not depend on the layout of the record.
func (k *kill) setOwnVote(record []byte) {
	scratch := filepath.Join(k.c.t.TempDir(), "state")
	if err := os.WriteFile(scratch, record, 0o600); err != nil {
		k.c.t.Error(err)
		return
	}
	state, err := raft.NewFilePersister(scratch).LoadState()
	if err != nil {
		k.c.t.Errorf("the record that %s was saving does not decode: %v", k.id, err)
		return
	}
	k.mu.Lock()
	k.ownVote = state.VotedFor == k.id
	k.mu.Unlock()
}

// mustHaveFired fails the test if the step that was meant to kill the node did
// not reach the write.
func (k *kill) mustHaveFired() {
	k.c.t.Helper()
	if !k.dead() {
		k.c.t.Fatalf("%s was not killed: the step did not reach the write", k.id)
	}
}

// crash stops the killed node as cluster.crash does, and then puts back what
// its process would have left on disk: the temporary file of a state write cut
// short, which replaceFile removed when the write failed.
func (k *kill) crash() {
	k.c.t.Helper()
	k.mustHaveFired()
	k.c.crash(k.id)
	k.mu.Lock()
	path, data := k.tmpPath, k.tmpBytes
	k.mu.Unlock()
	if path != "" && data != nil {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			k.c.t.Fatal(err)
		}
	}
}

// The places a write can be cut, as functions of its length n.
func cutNothing(int) int      { return 0 }
func cutInsideField(int) int  { return 3 } // inside the first field of a record, the magic of a state file
func cutAfterLength(int) int  { return 8 } // a log record's length and its checksum, and no more
func cutHalf(n int) int       { return n / 2 }
func cutLastByte(n int) int   { return n - 1 }
func cutEverything(n int) int { return n } // all of it reaches the file, and the process dies before the fsync

// logCuts are the places the process can die in the write of a log record:
// before its length is complete, after the length and its checksum (the
// shortest prefix that says how long the record is, logfile.go), part of the
// way through, one byte short, and complete but not fsynced.
var logCuts = []struct {
	name string
	cut  func(n int) int
}{
	{"nothing written", cutNothing},
	{"inside the first field", cutInsideField},
	{"the length and its checksum", cutAfterLength},
	{"half", cutHalf},
	{"all but the last byte", cutLastByte},
	{"everything, not fsynced", cutEverything},
}

// storedCommands returns the commands of the log that a new process reads from
// the files of the state file path, the way a restarted node does.
func storedCommands(t *testing.T, path string) []string {
	t.Helper()
	log, err := raft.NewFilePersister(path).LoadLog()
	if err != nil {
		t.Fatalf("loading the log of %s after the kill: %v", path, err)
	}
	return commands(log)
}

// fileSize returns the length of the file at path.
func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// TestClusterFollowerKilledMidLogWrite kills a follower in the write of the
// record that holds the entry "x" (longEntry), at each of several cut points. The leader
// and the other follower hold "x", which commits it. The dead follower's log
// file ends with a torn record, or with a whole one that was never fsynced; a
// new node over it holds the log it had before "x" in the first case and "x" in
// the second, never an error and never a partial entry, and catches up from the
// leader either way.
func TestClusterFollowerKilledMidLogWrite(t *testing.T) {
	for _, tc := range logCuts {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(killSeeds) {
				t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
					s := newKillStorage(t)
					c := startCluster(t, 3, seed, nodeOptions{openPersister: s.opener()})
					l := c.currentLeader()
					c.propose(l.ID, "a")
					c.propose(l.ID, "b")
					f := otherIDs(c.ids, l.ID)[0]
					logPath := s.persister(f).Path() + ".log"
					before := fileSize(t, logPath)

					k := c.killLogWrite(s, f, tc.cut)
					c.propose(l.ID, longEntry)
					k.mustHaveFired()
					if got := c.nodes[l.ID].Status().CommitIndex; got != 4 {
						t.Fatalf("leader CommitIndex = %d, want 4: \"x\" is on the leader and the follower that is still up", got)
					}
					if got, want := fileSize(t, logPath), before+int64(k.kept); got != want {
						t.Fatalf("%s's log file has %d bytes, want %d: the %d it had and the %d of the record that reached it", f, got, want, before, k.kept)
					}
					k.crash()

					want := []string{"", "a", "b"}
					if k.kept == k.size {
						want = append(want, longEntry) // a whole record needs no fsync to be read back
					}
					if got := storedCommands(t, logPath[:len(logPath)-len(".log")]); !slices.Equal(got, want) {
						t.Fatalf("a new process reads the log %q from the dead one's file, want %q", got, want)
					}

					// The others commit more while it is down, and its torn
					// tail is still in the file when it comes back.
					c.propose(l.ID, "y")
					c.recover(f)
					if got := commands(c.nodes[f].Log()); !slices.Equal(got, want) {
						t.Fatalf("%s restarted with the log %q, want %q", f, got, want)
					}
					final := c.converge()
					if got, want := commands(final), []string{"", "a", "b", longEntry, "y"}; !slices.Equal(got, want) {
						t.Errorf("the cluster converged on %q, want %q: a committed entry was lost or one that was never acknowledged appeared", got, want)
					}
				})
			}
		})
	}
}

// TestClusterLeaderKilledMidLogWrite kills a leader in the write of its own
// entry "x" (longEntry), before it has sent the entry to anyone. Propose fails and nothing
// acknowledged "x"; the others elect a new leader, which commits more, and the
// old leader comes back over a log file that ends with a torn record or, if
// the record was whole, with "x". Either way the new leader's log wins: "x" is
// replaced and the committed entries stay. This is the test that shows that
// the first append after a restart cuts a torn tail off: the new leader's
// records are shorter than the torn one, so a record written after the tail
// and not over it would leave garbage in the file (the follower test cannot
// show this, since its first record after the restart carries the long entry
// again).
func TestClusterLeaderKilledMidLogWrite(t *testing.T) {
	for _, tc := range logCuts {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(killSeeds) {
				t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
					s := newKillStorage(t)
					c := startCluster(t, 3, seed, nodeOptions{openPersister: s.opener()})
					l := c.currentLeader()
					c.propose(l.ID, "a")
					c.propose(l.ID, "b")
					statePath := s.persister(l.ID).Path()
					before := fileSize(t, statePath+".log")

					k := c.killLogWrite(s, l.ID, tc.cut)
					if _, _, ok := c.nodes[l.ID].Propose([]byte(longEntry)); ok {
						t.Fatal("Propose succeeded although its log write was killed")
					}
					k.mustHaveFired()
					if got, want := fileSize(t, statePath+".log"), before+int64(k.kept); got != want {
						t.Fatalf("%s's log file has %d bytes, want %d", l.ID, got, want)
					}
					k.crash()

					want := []string{"", "a", "b"}
					if k.kept == k.size {
						want = append(want, longEntry)
					}
					if got := storedCommands(t, statePath); !slices.Equal(got, want) {
						t.Fatalf("a new process reads the log %q from the dead one's file, want %q", got, want)
					}

					rest := otherIDs(c.ids, l.ID)
					var next raft.Status
					c.fireUntil(100, "a new leader among "+fmt.Sprint(rest), func() bool {
						var ok bool
						next, ok = c.leaderAmong(rest, l.Term)
						return ok
					})
					c.propose(next.ID, "y")

					c.recover(l.ID)
					if got := commands(c.nodes[l.ID].Log()); !slices.Equal(got, want) {
						t.Fatalf("%s restarted with the log %q, want %q", l.ID, got, want)
					}
					final := c.converge()
					if got, want := commands(final), []string{"", "a", "b", "", "y"}; !slices.Equal(got, want) {
						t.Errorf("the cluster converged on %q, want %q: the new leader's no-op and \"y\" after the committed entries, and no \"x\"", got, want)
					}
				})
			}
		})
	}
}

// stateKills are the places the process can die in a save of the state file.
var stateKills = []struct {
	name  string
	stage killStage
	cut   func(n int) int
}{
	{"temporary file, nothing written", killWritingTemp, cutNothing},
	{"temporary file, inside the magic", killWritingTemp, cutInsideField},
	{"temporary file, half", killWritingTemp, cutHalf},
	{"temporary file, all but the last byte", killWritingTemp, cutLastByte},
	{"temporary file, everything, not fsynced", killWritingTemp, cutEverything},
	{"after the rename, before the directory fsync", killAfterRename, nil},
}

// TestClusterNodeKilledMidStateWrite kills a node in the save of its state,
// which a node makes when it votes or learns of a higher term and before it
// acts on either (D008). A follower of a leader that is cut off from it and its
// peer is killed in its first save of the next election, as a candidate saving
// its own vote or as a voter saving a granted one. The state file then holds the
// record from before (a torn temporary file is not the state), or, if the
// process died after the rename, the new one. A new node over it starts from
// that, and the cluster, healed, elects a leader and converges: the dead node
// never acted on the vote it was saving, so the term that it stopped in has at
// most one leader (settle).
//
// Run for each of the two followers and several seeds, the kill falls on
// either role; the test requires both across the run.
func TestClusterNodeKilledMidStateWrite(t *testing.T) {
	for _, tc := range stateKills {
		t.Run(tc.name, func(t *testing.T) {
			roles := map[bool]int{} // by ownVote
			// ran counts the subtests that started, so that the check of the
			// roles below is made only when the whole table ran: with -run
			// selecting a subtest it could not hold.
			ran := 0
			for seed := range uint64(killSeeds) {
				for pick := range 2 {
					t.Run(fmt.Sprintf("seed %d node %d", seed, pick), func(t *testing.T) {
						ran++
						s := newKillStorage(t)
						c := startCluster(t, 3, seed, nodeOptions{openPersister: s.opener()})
						first := c.currentLeader()
						c.propose(first.ID, "a")
						rest := otherIDs(c.ids, first.ID)
						victim := rest[pick]
						statePath := s.persister(victim).Path()
						oldState, err := raft.NewFilePersister(statePath).LoadState()
						if err != nil {
							t.Fatal(err)
						}
						if oldState.CurrentTerm != first.Term {
							t.Fatalf("%s's state file holds term %d, want %d", victim, oldState.CurrentTerm, first.Term)
						}

						k := c.killStateWrite(s, victim, tc.stage, tc.cut)
						c.net.Partition([]string{first.ID}, rest)
						c.fireUntil(100, victim+" killed in a state save", k.dead)
						k.crash()
						roles[k.ownVote]++

						newState, err := raft.NewFilePersister(statePath).LoadState()
						if err != nil {
							t.Fatalf("a new process cannot read the state file of the dead one: %v", err)
						}
						if tc.stage == killWritingTemp && newState != oldState {
							t.Fatalf("state file after the kill = %+v, want the record from before, %+v", newState, oldState)
						}
						if tc.stage == killAfterRename && newState.CurrentTerm <= oldState.CurrentTerm {
							t.Fatalf("state file after the kill = %+v, want the new record, in a term above %d", newState, oldState.CurrentTerm)
						}

						// The two nodes that are left cannot elect anyone while the
						// partition holds, since each of them needs the other's vote;
						// healed, they can.
						c.net.Heal()
						var next raft.Status
						c.fireUntil(100, "a leader of a later term", func() bool {
							var ok bool
							next, ok = c.leaderAmong(c.running(), first.Term)
							return ok
						})
						c.propose(next.ID, "b")

						c.recover(victim)
						if st := c.nodes[victim].Status(); st.Term != newState.CurrentTerm || st.VotedFor != newState.VotedFor {
							t.Fatalf("%s restarted in term %d voting for %q, want what the file holds: term %d, %q", victim, st.Term, st.VotedFor, newState.CurrentTerm, newState.VotedFor)
						}
						final := c.converge()
						if got := commands(final); len(got) < 3 || got[1] != "a" || got[len(got)-1] != "b" {
							t.Errorf("the cluster converged on %q, want \"a\" and \"b\" kept, in order", got)
						}
					})
				}
			}
			if ran == 2*killSeeds && (roles[true] == 0 || roles[false] == 0) {
				t.Errorf("the kills fell on %d candidates and %d voters: the test needs both", roles[true], roles[false])
			}
		})
	}
}
