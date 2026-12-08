package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// sessionsOf returns a copy of the store's client session table.
func sessionsOf(s *Store) map[string]uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.sessions)
}

// request applies the put of key to value as request req of client at the
// next index.
func request(s *Store, client string, req uint64, key, value string) {
	s.Apply(s.LastApplied()+1, EncodeRequest(client, req, EncodePut(key, value)))
}

// TestSnapshotEncoding pins the bytes of a snapshot, which is the format
// described in the package documentation.
func TestSnapshotEncoding(t *testing.T) {
	s := New()
	put(s, "b", "2")
	request(s, "c", 7, "a", "1")

	want := []byte{
		0x01,           // version
		0x02,           // lastApplied
		0x02,           // two keys
		1, 'a', 1, '1', // a=1
		1, 'b', 1, '2', // b=2
		0x01,         // one client
		1, 'c', 0x07, // c: request 7
	}
	if got := s.Snapshot(); !bytes.Equal(got, want) {
		t.Errorf("Snapshot() = % x\nwant          % x", got, want)
	}

	empty := []byte{0x01, 0x00, 0x00, 0x00}
	if got := New().Snapshot(); !bytes.Equal(got, empty) {
		t.Errorf("Snapshot() of an empty store = % x, want % x", got, empty)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	tests := []struct {
		name  string
		build func(s *Store)
	}{
		{"empty store", func(s *Store) {}},
		{"only the no-op", func(s *Store) { s.Apply(1, nil) }},
		{"simple keys", func(s *Store) {
			put(s, "a", "1")
			put(s, "b", "2")
			put(s, "a", "3")
		}},
		{"binary keys and values", func(s *Store) {
			put(s, "\x00\xff\x01", "\x00\x00")
			put(s, "\xfe", string([]byte{0, 1, 2, 0x80, 0xff}))
			put(s, "multi\nline", "tab\tvalue")
		}},
		{"empty key and empty value", func(s *Store) {
			put(s, "", "")
			put(s, "k", "")
			put(s, "", "x")
		}},
		{"long value", func(s *Store) {
			put(s, "big", strings.Repeat("x", 100_000))
		}},
		{"keys applied then deleted", func(s *Store) {
			put(s, "gone", "1")
			put(s, "kept", "2")
			del(s, "gone")
			del(s, "never existed")
		}},
		{"every key deleted", func(s *Store) {
			put(s, "a", "1")
			del(s, "a")
		}},
		{"client sessions", func(s *Store) {
			request(s, "alice", 3, "x", "1")
			request(s, "bob", 1, "y", "2")
			request(s, "alice", 9, "x", "3")
			request(s, "bob", 1, "y", "ignored duplicate")
			s.Apply(s.LastApplied()+1, nil)
			s.Apply(s.LastApplied()+1, []byte{0xff}) // malformed, index still counts
		}},
		{"session whose key was deleted", func(s *Store) {
			request(s, "alice", 1, "x", "1")
			s.Apply(s.LastApplied()+1, EncodeRequest("alice", 2, EncodeDelete("x")))
		}},
		{"request ID 0, which Apply records", func(s *Store) {
			request(s, "alice", 0, "x", "1")
		}},
		{"binary client ID", func(s *Store) {
			request(s, "\x00\xff", 18446744073709551615, "k", "v")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := New()
			tt.build(src)
			data := src.Snapshot()

			dst := New()
			if err := dst.Restore(data); err != nil {
				t.Fatalf("Restore: %v", err)
			}
			if got, want := contents(dst), contents(src); !reflect.DeepEqual(got, want) {
				t.Errorf("map after Restore = %q, want %q", got, want)
			}
			if got, want := sessionsOf(dst), sessionsOf(src); !reflect.DeepEqual(got, want) {
				t.Errorf("sessions after Restore = %v, want %v", got, want)
			}
			if got, want := dst.LastApplied(), src.LastApplied(); got != want {
				t.Errorf("LastApplied after Restore = %d, want %d", got, want)
			}
			if again := dst.Snapshot(); !bytes.Equal(again, data) {
				t.Errorf("snapshot of the restored store differs from the original:\n got % x\nwant % x", again, data)
			}
		})
	}
}

// TestSnapshotIsDeterministic reaches one state by two different histories
// and expects the same bytes, whatever order the maps iterate in.
func TestSnapshotIsDeterministic(t *testing.T) {
	a, b := New(), New()
	for i := range 200 {
		k := fmt.Sprintf("key-%03d", i)
		put(a, k, "v")
		request(a, fmt.Sprintf("client-%03d", i), 1, k, "v")
	}
	// b reaches the same map and sessions by a different history: the
	// requests first, in reverse order, then plain puts of the same pairs.
	for i := 199; i >= 0; i-- {
		b.Apply(b.LastApplied()+1, EncodeRequest(fmt.Sprintf("client-%03d", i), 1, EncodePut(fmt.Sprintf("key-%03d", i), "v")))
	}
	for i := range 200 {
		put(b, fmt.Sprintf("key-%03d", i), "v")
	}
	// Both applied 400 commands and hold the same map and sessions.
	if a.LastApplied() != b.LastApplied() {
		t.Fatalf("test setup: LastApplied %d vs %d", a.LastApplied(), b.LastApplied())
	}
	first := a.Snapshot()
	for range 5 {
		if got := a.Snapshot(); !bytes.Equal(got, first) {
			t.Fatal("two snapshots of an unchanged store differ")
		}
	}
	if got := b.Snapshot(); !bytes.Equal(got, first) {
		t.Error("equal states have different snapshots")
	}
}

// TestRestoreReplacesState checks that Restore discards what the store held,
// including keys and sessions the snapshot does not have.
func TestRestoreReplacesState(t *testing.T) {
	src := New()
	put(src, "a", "from snapshot")
	request(src, "alice", 5, "b", "1")
	data := src.Snapshot()

	dst := New()
	put(dst, "stale", "x")
	put(dst, "a", "old")
	request(dst, "carol", 100, "c", "1")
	request(dst, "alice", 50, "d", "1")
	for i := 0; i < 10; i++ {
		put(dst, "more", "x")
	}
	if err := dst.Restore(data); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if got, want := contents(dst), map[string]string{"a": "from snapshot", "b": "1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("map = %q, want %q", got, want)
	}
	if got, want := sessionsOf(dst), map[string]uint64{"alice": 5}; !reflect.DeepEqual(got, want) {
		t.Errorf("sessions = %v, want %v: carol must be gone and alice's number lowered", got, want)
	}
	if got, want := dst.LastApplied(), src.LastApplied(); got != want {
		t.Errorf("LastApplied = %d, want %d, even though it was higher before", got, want)
	}
}

// TestRestoredSessionsStillSkipDuplicates is the reason the snapshot carries
// the session table: a replica restored from it must skip the same requests
// as a replica that applied the whole log.
func TestRestoredSessionsStillSkipDuplicates(t *testing.T) {
	full := New() // applied the whole log
	request(full, "alice", 1, "x", "first")
	request(full, "bob", 4, "y", "bob's")
	put(full, "x", "other client")
	data := full.Snapshot()

	restored, logs := newTestStore()
	if err := restored.Restore(data); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	// The retry of alice's request 1, and a stale request of bob's, arrive after
	// the snapshot's index. Both must change nothing, on both replicas.
	retry := EncodeRequest("alice", 1, EncodePut("x", "first"))
	stale := EncodeRequest("bob", 3, EncodePut("y", "stale"))
	next := full.LastApplied() + 1
	for _, s := range []*Store{full, restored} {
		s.Apply(next, retry)
		s.Apply(next+1, stale)
	}
	if v, _ := restored.Get("x"); v != "other client" {
		t.Errorf("x = %q after the duplicate, want the other client's value", v)
	}
	if v, _ := restored.Get("y"); v != "bob's" {
		t.Errorf("y = %q after a stale request, want bob's", v)
	}
	if !reflect.DeepEqual(contents(restored), contents(full)) || !bytes.Equal(restored.Snapshot(), full.Snapshot()) {
		t.Error("the restored replica diverged from the one that applied the whole log")
	}
	if strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("Apply after Restore logged an error:\n%s", logs)
	}

	// A new request of alice's is executed, and the next index is accepted.
	restored.Apply(next+2, EncodeRequest("alice", 2, EncodePut("x", "second")))
	if v, _ := restored.Get("x"); v != "second" {
		t.Errorf("x = %q after alice's request 2, want second", v)
	}
	if got := restored.LastApplied(); got != next+2 {
		t.Errorf("LastApplied = %d, want %d", got, next+2)
	}

	// An index the snapshot covers is refused, as for any applied index.
	restored.Apply(1, EncodePut("old", "entry"))
	if _, err := restored.Get("old"); err == nil {
		t.Error("an entry at an index the snapshot covers was applied")
	}
}

// snapshotBytes builds a snapshot from raw fields, so that tests can write
// the ones Snapshot never produces.
type snapshotBytes struct{ b []byte }

func newRaw(version byte) *snapshotBytes { return &snapshotBytes{b: []byte{version}} }
func (r *snapshotBytes) u(n uint64) *snapshotBytes {
	r.b = binary.AppendUvarint(r.b, n)
	return r
}
func (r *snapshotBytes) s(x string) *snapshotBytes { r.b = appendString(r.b, x); return r }
func (r *snapshotBytes) raw(x ...byte) *snapshotBytes {
	r.b = append(r.b, x...)
	return r
}
func (r *snapshotBytes) bytes() []byte { return r.b }

func TestRestoreRejectsMalformed(t *testing.T) {
	overlong := append(bytes.Repeat([]byte{0xff}, 10), 0x7f) // does not fit 64 bits
	tests := []struct {
		name string
		data []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"version in a longer form", []byte{0x81, 0x00, 0, 0, 0}},
		{"unknown version", newRaw(2).u(0).u(0).u(0).bytes()},
		{"version 0", newRaw(0).u(0).u(0).u(0).bytes()},
		{"only the version", []byte{1}},
		{"last applied overflows 64 bits", newRaw(1).raw(overlong...).u(0).u(0).bytes()},
		{"last applied overflows int", newRaw(1).u(1 << 63).u(0).u(0).bytes()},
		{"key count missing", newRaw(1).u(5).bytes()},
		{"key count larger than the bytes left", newRaw(1).u(0).u(3).s("a").s("1").u(0).bytes()},
		{"huge key count", newRaw(1).u(0).u(1 << 62).u(0).bytes()},
		{"key count overflows 64 bits", newRaw(1).u(0).raw(overlong...).bytes()},
		{"key truncated", newRaw(1).u(0).u(1).u(5).raw('a', 'b').u(0).bytes()},
		{"value missing", newRaw(1).u(0).u(1).s("a").u(0).bytes()},
		{"client count missing", newRaw(1).u(0).u(0).bytes()},
		{"huge client count", newRaw(1).u(0).u(0).u(1 << 62).bytes()},
		{"client count larger than the bytes left", newRaw(1).u(0).u(0).u(2).s("a").u(1).bytes()},
		{"request ID missing", newRaw(1).u(0).u(0).u(1).s("a").bytes()},
		{"request ID overflows 64 bits", newRaw(1).u(0).u(0).u(1).s("a").raw(overlong...).bytes()},
		{"trailing byte", append(newRaw(1).u(0).u(0).u(0).bytes(), 0)},
		{"trailing bytes after entries", append(newRaw(1).u(2).u(1).s("a").s("1").u(1).s("c").u(1).bytes(), 1, 2)},
		{"keys out of order", newRaw(1).u(2).u(2).s("b").s("1").s("a").s("2").u(0).bytes()},
		{"duplicate key", newRaw(1).u(2).u(2).s("a").s("1").s("a").s("2").u(0).bytes()},
		{"clients out of order", newRaw(1).u(0).u(0).u(2).s("b").u(1).s("a").u(1).bytes()},
		{"duplicate client", newRaw(1).u(0).u(0).u(2).s("a").u(1).s("a").u(2).bytes()},
		{"empty client ID", newRaw(1).u(0).u(0).u(1).s("").u(1).bytes()},
		{"non-empty state with last applied 0", newRaw(1).u(0).u(1).s("a").s("1").u(0).bytes()},
		{"sessions with last applied 0", newRaw(1).u(0).u(0).u(1).s("a").u(1).bytes()},
		{"last applied not in shortest form", newRaw(1).raw(0x81, 0x00).u(0).u(0).bytes()},
		{"key count not in shortest form", newRaw(1).u(0).raw(0x80, 0x00).u(0).bytes()},
		{"key length not in shortest form", newRaw(1).u(1).u(1).raw(0x81, 0x00, 'a').s("1").u(0).bytes()},
		{"request ID not in shortest form", newRaw(1).u(1).u(0).u(1).s("a").raw(0x81, 0x00).bytes()},
	}

	// The store is non-empty so that "unchanged" means something.
	base := func() *Store {
		s := New()
		put(s, "keep", "me")
		request(s, "alice", 2, "x", "y")
		return s
	}
	want := base()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := base()
			err := s.Restore(tt.data)
			if !errors.Is(err, ErrMalformedSnapshot) {
				t.Fatalf("Restore(% x) error = %v, want ErrMalformedSnapshot", tt.data, err)
			}
			if !reflect.DeepEqual(contents(s), contents(want)) ||
				!reflect.DeepEqual(sessionsOf(s), sessionsOf(want)) ||
				s.LastApplied() != want.LastApplied() {
				t.Error("a rejected snapshot changed the store")
			}
		})
	}
}

// TestRestoreRejectsEveryTruncation cuts a snapshot at every length: the
// counts in it say how much is missing, so no proper prefix is valid.
func TestRestoreRejectsEveryTruncation(t *testing.T) {
	src := New()
	put(src, "a", "1")
	put(src, "\x00b", strings.Repeat("v", 300)) // a two-byte length
	request(src, "alice", 1<<40, "c", "3")      // a multi-byte request ID
	request(src, "bob", 2, "d", "4")
	data := src.Snapshot()

	for n := range len(data) {
		dst := New()
		if err := dst.Restore(data[:n]); !errors.Is(err, ErrMalformedSnapshot) {
			t.Errorf("Restore of the first %d of %d bytes: error = %v, want ErrMalformedSnapshot", n, len(data), err)
		}
		if dst.Len() != 0 || dst.LastApplied() != 0 || len(sessionsOf(dst)) != 0 {
			t.Errorf("Restore of the first %d bytes changed the store", n)
		}
	}
	if err := New().Restore(data); err != nil {
		t.Fatalf("Restore of the whole snapshot: %v", err)
	}
}

// TestRestoreDoesNotRetainData checks that the store copies out of the bytes
// it is given.
func TestRestoreDoesNotRetainData(t *testing.T) {
	src := New()
	put(src, "key", "value")
	request(src, "client", 1, "k2", "v2")
	data := src.Snapshot()
	want := bytes.Clone(data)

	dst := New()
	if err := dst.Restore(data); err != nil {
		t.Fatal(err)
	}
	for i := range data {
		data[i] = 0xAA
	}
	if v, err := dst.Get("key"); err != nil || v != "value" {
		t.Errorf("Get(key) = (%q, %v) after the input was overwritten", v, err)
	}
	if got := dst.Snapshot(); !bytes.Equal(got, want) {
		t.Error("restored state changed when the input bytes did")
	}
}

// TestSnapshotDuringApply takes snapshots while Apply runs. Command i puts
// key i and is request i of one client, so a snapshot that comes from a single
// instant with LastApplied = n holds exactly keys 1..n and session n. Run it
// with -race.
func TestSnapshotDuringApply(t *testing.T) {
	const n = 2000
	s := New()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		for i := 1; i <= n; i++ {
			s.Apply(i, EncodeRequest("c", uint64(i), EncodePut(fmt.Sprintf("k%d", i), "v")))
		}
	}()

	check := func(data []byte) int {
		r := New()
		if err := r.Restore(data); err != nil {
			t.Fatalf("Restore of a snapshot taken during Apply: %v", err)
		}
		last := r.LastApplied()
		if r.Len() != last {
			t.Fatalf("snapshot at index %d holds %d keys: the map and LastApplied are from different instants", last, r.Len())
		}
		if last > 0 {
			if _, err := r.Get(fmt.Sprintf("k%d", last)); err != nil {
				t.Fatalf("snapshot at index %d lacks key k%d", last, last)
			}
			if got := sessionsOf(r)["c"]; got != uint64(last) {
				t.Fatalf("snapshot at index %d has session request %d: sessions and LastApplied are from different instants", last, got)
			}
		}
		return last
	}

	last, distinct := 0, 0
	for stop := false; !stop; {
		select {
		case <-done:
			stop = true // take one more snapshot, after the last Apply
		default:
		}
		if got := check(s.Snapshot()); got < last {
			t.Fatalf("a later snapshot is at index %d, before an earlier one at %d", got, last)
		} else {
			if got > last {
				distinct++
			}
			last = got
		}
	}
	wg.Wait()
	t.Logf("%d snapshots at distinct indices were taken while Apply ran", distinct)
	if last != n {
		t.Errorf("the last snapshot, taken after Apply finished, is at index %d, want %d", last, n)
	}
}

// TestRestoreDuringReads runs Restore against concurrent readers and
// snapshots; it exists for the race detector.
func TestRestoreDuringReads(t *testing.T) {
	src := New()
	put(src, "a", "1")
	data := src.Snapshot()

	s := New()
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				_, _ = s.Get("a")
				_ = s.Len()
				_ = s.LastApplied()
				_ = s.Snapshot()
			}
		}()
	}
	for range 200 {
		if err := s.Restore(data); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	if v, _ := s.Get("a"); v != "1" {
		t.Errorf("a = %q after the restores", v)
	}
}

// TestRestoreOfSnapshotAlwaysSucceeds applies random commands, the kinds
// DecodeCommand accepts (request ID 0 and an empty key included) next to ones
// it does not, and checks that whatever Apply could reach, Restore accepts the
// snapshot and the restored store snapshots to the same bytes.
func TestRestoreOfSnapshotAlwaysSucceeds(t *testing.T) {
	for seed := range uint64(30) {
		rng := rand.New(rand.NewPCG(seed, 1))
		pick := func(options ...string) string { return options[rng.IntN(len(options))] }
		s := New()
		for range 1 + rng.IntN(60) {
			key := pick("", "a", "b", "\x00", "long-"+strings.Repeat("k", rng.IntN(200)))
			value := pick("", "v", "\xff\x00", strings.Repeat("x", rng.IntN(300)))
			var command []byte
			switch rng.IntN(5) {
			case 0:
				command = EncodePut(key, value)
			case 1:
				command = EncodeDelete(key)
			case 2:
				command = EncodeRequest(pick("a", "b", "\x00", "client-"+strings.Repeat("c", rng.IntN(200))),
					rng.Uint64N(4)*rng.Uint64N(1<<(1+rng.UintN(63))), EncodePut(key, value))
			case 3:
				command = nil // a no-op
			default:
				command = []byte{0xff, 1, 2} // malformed
			}
			s.Apply(s.LastApplied()+1, command)
		}
		data := s.Snapshot()
		r := New()
		if err := r.Restore(data); err != nil {
			t.Fatalf("seed %d: Restore(Snapshot()) = %v", seed, err)
		}
		if got := r.Snapshot(); !bytes.Equal(got, data) {
			t.Fatalf("seed %d: restored store snapshots to different bytes", seed)
		}
	}
}

// FuzzRestore checks two things about arbitrary input: Restore does not
// panic, and if it accepts the bytes, Snapshot gives them back exactly (one
// encoding per state), whatever the store held before.
func FuzzRestore(f *testing.F) {
	s := New()
	f.Add(s.Snapshot())
	put(s, "a", "1")
	request(s, "alice", 3, "b", "\x00\xff")
	request(s, "bob", 0, "c", "")
	f.Add(s.Snapshot())
	f.Add([]byte{})
	f.Add([]byte{1, 0x80, 0, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		dst := New()
		put(dst, "before", "x")
		if err := dst.Restore(data); err != nil {
			if !errors.Is(err, ErrMalformedSnapshot) {
				t.Fatalf("error %v does not wrap ErrMalformedSnapshot", err)
			}
			if v, _ := dst.Get("before"); v != "x" || dst.LastApplied() != 1 {
				t.Fatal("a rejected snapshot changed the store")
			}
			return
		}
		if got := dst.Snapshot(); !bytes.Equal(got, data) {
			t.Fatalf("accepted % x but Snapshot gives % x", data, got)
		}
	})
}
