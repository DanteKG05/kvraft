// Package linearize decides whether a recorded history of key-value
// operations is linearizable: whether every operation can be given one
// instant between its call and its return at which it took effect, such that
// the operations, run one after another in that order against a plain map,
// give the results the clients saw.
//
// Cluster tests check Raft's internal invariants; this package checks what a
// client can observe, so that a fault-injection run can be judged by its
// history alone (DECISIONS.md D035).
//
// # Recording a history
//
// Record one Op per operation, not per attempt: a write retried under the
// same request ID (D020) is one Op, from its first call to the return that
// answered it. Give every Put a value of its own where possible, which keeps
// the search cheap (see below) and catches more: a read then shows exactly
// which write it saw.
//
// An operation with no known outcome, such as a write that timed out, gets
// Return = NoReturn: it may have taken effect at any time after its call, or
// never. Leave an operation out only if it certainly had no effect.
//
// # What it does not check
//
// Each operation touches one key, so there are no multi-key operations or
// transactions. Keys are checked one at a time, which is enough because a
// history is linearizable exactly when its part for each object is (Herlihy
// and Wing). The only clock is the timestamps in the history: Check cannot
// tell whether they were recorded correctly.
//
// # The search
//
// Check is the Wing and Gong search: repeatedly pick an operation that no
// other unplaced operation returned before, apply it to the model, and
// backtrack when no operation fits. Positions already found to lead nowhere
// are remembered, so among operations that returned the cost grows
// exponentially only with how many on one key overlap. Deciding
// linearizability is NP-complete, so some factor like this has to remain:
// keep the number of clients working on one key small. A history that is not
// linearizable costs far more than one that is, since every order has to be
// ruled out.
//
// Two rules keep the number of orders tried small. A read that sees the
// current state is placed at once, without trying anything else. And a write
// that never returned, which overlaps everything after it, is not picked like
// the others: it matters only if a read sees it, so it is placed just before
// a read that needs it, or not at all.
//
// Lost writes of the same value are what these rules handle worst, since a
// position can be reached having spent different numbers of them. A long
// history that has many and is not linearizable can take minutes. Deletes all
// write the same thing, but puts need not.
package linearize

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"slices"
)

// Kind is what an operation does with its key.
type Kind int

const (
	// Put stores Input under the key.
	Put Kind = iota + 1
	// Delete removes the key. Deleting a missing key changes nothing.
	Delete
	// Get reads the key into Output and Found.
	Get
)

// String returns "put", "delete" or "get".
func (k Kind) String() string {
	switch k {
	case Put:
		return "put"
	case Delete:
		return "delete"
	case Get:
		return "get"
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// NoReturn is the Return of an operation that never returned.
const NoReturn int64 = math.MaxInt64

// Op is one operation of a history.
type Op struct {
	// Client names who issued the operation. Check does not use it; it is
	// there to make a witness readable.
	Client string
	Key    string
	Kind   Kind
	// Input is the value a Put writes.
	Input string
	// Output and Found are what a Get returned: the value, and whether the
	// key existed. Output is ignored if Found is false.
	Output string
	Found  bool
	// Call and Return are when the operation was issued and when its answer
	// arrived, on any one clock, such as a counter shared by the clients.
	// One operation is before another only if its Return is less than the
	// other's Call; equal timestamps overlap.
	Call, Return int64
}

// String formats op on one line, for test failures.
func (op Op) String() string {
	s := fmt.Sprintf("%s %v %q", op.Client, op.Kind, op.Key)
	switch {
	case op.Kind == Put:
		s += fmt.Sprintf(" = %q", op.Input)
	case op.Kind == Get && op.Return == NoReturn:
	case op.Kind == Get && op.Found:
		s += fmt.Sprintf(" -> %q", op.Output)
	case op.Kind == Get:
		s += " -> not found"
	}
	if op.Return == NoReturn {
		return s + fmt.Sprintf(" [%d, no return]", op.Call)
	}
	return s + fmt.Sprintf(" [%d, %d]", op.Call, op.Return)
}

// Check reports whether history, in any order, is linearizable against a map
// that starts empty.
//
// If it is, witness is nil. If it is not, witness is evidence for one key,
// the first in byte order that fails: every operation on that key called up to
// the earliest return at which the history can no longer be explained. The
// last of them is a read that returned then, so its answer is the one that
// could not be explained (one of them, if several returned at once), and the
// rest are in call order. The witness is not linearizable on its own either.
//
// Check panics on a history that cannot have been recorded: an unknown Kind,
// or a Return before its Call.
func Check(history []Op) (ok bool, witness []Op) {
	byKey := make(map[string][]Op)
	for _, op := range history {
		if op.Kind < Put || op.Kind > Get {
			panic(fmt.Sprintf("linearize: unknown kind in %v", op))
		}
		if op.Return < op.Call {
			panic(fmt.Sprintf("linearize: return before call in %v", op))
		}
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		ops := byKey[key]
		slices.SortStableFunc(ops, func(a, b Op) int { return cmp.Compare(a.Call, b.Call) })
		if ok, stuck := linearize(ops); !ok {
			return false, evidence(ops, stuck)
		}
	}
	return true, nil
}

// evidence returns the witness Check documents, given one key's history in
// call order and the return at which it stops being explicable.
func evidence(ops []Op, stuck int64) []Op {
	var called []Op
	for _, op := range ops {
		if op.Call <= stuck {
			called = append(called, op)
		}
	}
	// A write can be applied to any state, so the search gets past the
	// return of every write: what it is stuck on is a read.
	i := slices.IndexFunc(called, func(op Op) bool { return op.Kind == Get && op.Return == stuck })
	read := called[i]
	return append(slices.Delete(called, i, i+1), read)
}

// value is the model's state for one key. The zero value is a missing key.
type value struct {
	found bool
	data  string
}

// after returns the state of the key just after op: what a write leaves, or
// what a read saw, which it does not change.
func (op Op) after() value {
	switch {
	case op.Kind == Put:
		return value{found: true, data: op.Input}
	case op.Kind == Get && op.Found:
		return value{found: true, data: op.Output}
	}
	return value{}
}

// search is the state of one key's depth-first search for an order.
type search struct {
	returned []Op   // operations that returned, in call order
	writes   []Op   // puts and deletes that never returned, in call order
	placed   bitset // which of returned are in the order so far
	used     bitset // which of writes are
	left     int    // operations of returned still to place
	// stuck is how far the search got: the latest, over the positions it
	// visited, of the earliest return among the unplaced operations. Some
	// order places everything that returned before stuck; if the search
	// fails, none also places all that returned at stuck.
	stuck int64
	// deadEnds holds, for each position that failed, which writes had been
	// used on reaching it.
	deadEnds map[position][]bitset
}

// position is the part of the search state that has to match exactly for one
// attempt to stand for another.
type position struct {
	placed string
	state  value
}

// linearize reports whether ops, one key's history in call order, is
// linearizable. If it is not, stuck is the earliest return at which the
// history can no longer be explained: what had happened before then can be.
func linearize(ops []Op) (ok bool, stuck int64) {
	s := search{stuck: math.MinInt64}
	for _, op := range ops {
		switch {
		case op.Return != NoReturn:
			s.returned = append(s.returned, op)
		case op.Kind != Get: // a read that never returned constrains nothing
			s.writes = append(s.writes, op)
		}
	}
	s.placed = newBitset(len(s.returned))
	s.used = newBitset(len(s.writes))
	s.left = len(s.returned)
	s.deadEnds = make(map[position][]bitset)
	ok = s.from(value{}, 0)
	return ok, s.stuck
}

// from reports whether the unplaced operations can be ordered, starting with
// the key in state. Every operation of returned before first is placed.
func (s *search) from(state value, first int) bool {
	if s.left == 0 {
		return true
	}
	for s.placed.has(first) {
		first++
	}
	// An earlier attempt failed here having used only writes that this one
	// has used too. It had every option this one has, so this one fails.
	here := position{s.placed.key(), state}
	for _, used := range s.deadEnds[here] {
		if used.subsetOf(s.used) {
			return false
		}
	}
	// An operation can be next only if no unplaced one returned before it was
	// called. Operations are in call order, so the scan can stop at the first
	// one called after the earliest return seen.
	earliest, end := NoReturn, first
	for ; end < len(s.returned) && s.returned[end].Call <= earliest; end++ {
		if !s.placed.has(end) {
			earliest = min(earliest, s.returned[end].Return)
		}
	}
	s.stuck = max(s.stuck, earliest)
	// A read of the current state can always go next: it changes nothing, so
	// an order that has it later is still an order with it moved here. No
	// other choice needs trying.
	for i := first; i < end; i++ {
		op := s.returned[i]
		if !s.placed.has(i) && op.Call <= earliest && op.Kind == Get && op.after() == state {
			return s.place(i, state, first) || s.deadEnd(here)
		}
	}
	// Then the writes that returned, and only after them the reads that
	// spend a write that never returned, so that a position tends to be
	// reached first with the fewest spent.
	for i := first; i < end; i++ {
		op := s.returned[i]
		if !s.placed.has(i) && op.Call <= earliest && op.Kind != Get && s.place(i, op.after(), first) {
			return true
		}
	}
	for i := first; i < end; i++ {
		op := s.returned[i]
		if s.placed.has(i) || op.Call > earliest || op.Kind != Get {
			continue
		}
		// This read does not see the current state. The writes that returned
		// were tried above, so what is left is to put one that never returned
		// just before it.
		write := s.firstUnused(op.after(), earliest)
		if write < 0 {
			continue
		}
		s.used.set(write)
		found := s.place(i, op.after(), first)
		s.used.clear(write)
		if found {
			return true
		}
	}
	return s.deadEnd(here)
}

// deadEnd records that the search failed from here with the writes now used,
// and returns false.
func (s *search) deadEnd(here position) bool {
	s.deadEnds[here] = append(s.deadEnds[here], slices.Clone(s.used))
	return false
}

// place puts returned[i] next in the order, leaving the key in state next,
// searches on from there, and takes it out again.
func (s *search) place(i int, next value, first int) bool {
	s.placed.set(i)
	s.left--
	found := s.from(next, first)
	s.placed.clear(i)
	s.left++
	return found
}

// firstUnused returns the first unused write that leaves the key in state
// want and was called no later than by, or -1. Writes with the same effect
// that never returned are interchangeable once called, so taking the earliest
// is enough.
func (s *search) firstUnused(want value, by int64) int {
	for i, w := range s.writes {
		if w.Call > by {
			break
		}
		if !s.used.has(i) && w.after() == want {
			return i
		}
	}
	return -1
}

// bitset is a fixed-size set of small non-negative integers.
type bitset []uint64

func newBitset(n int) bitset { return make(bitset, (n+63)/64) }

func (b bitset) has(i int) bool { return b[i/64]&(1<<(i%64)) != 0 }
func (b bitset) set(i int)      { b[i/64] |= 1 << (i % 64) }
func (b bitset) clear(i int)    { b[i/64] &^= 1 << (i % 64) }

// subsetOf reports whether every member of b is in other, which has the same
// size.
func (b bitset) subsetOf(other bitset) bool {
	for i, word := range b {
		if word&^other[i] != 0 {
			return false
		}
	}
	return true
}

// key returns b as a string, to use in a map key.
func (b bitset) key() string {
	buf := make([]byte, 0, 8*len(b))
	for _, word := range b {
		buf = binary.LittleEndian.AppendUint64(buf, word)
	}
	return string(buf)
}
