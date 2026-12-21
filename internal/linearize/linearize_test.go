package linearize

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// Constructors for hand-made histories. Each client issues one operation, so
// the client name doubles as the operation's name.

func put(client, key, v string, call, ret int64) Op {
	return Op{Client: client, Key: key, Kind: Put, Input: v, Call: call, Return: ret}
}

func del(client, key string, call, ret int64) Op {
	return Op{Client: client, Key: key, Kind: Delete, Call: call, Return: ret}
}

func get(client, key, v string, call, ret int64) Op {
	return Op{Client: client, Key: key, Kind: Get, Output: v, Found: true, Call: call, Return: ret}
}

func missing(client, key string, call, ret int64) Op {
	return Op{Client: client, Key: key, Kind: Get, Call: call, Return: ret}
}

func TestCheck(t *testing.T) {
	const never = NoReturn
	tests := []struct {
		name    string
		history []Op
		// violation lists the clients of the witness; empty means the
		// history is linearizable.
		violation string
	}{
		{name: "empty"},
		{name: "sequential", history: []Op{
			missing("a", "k", 0, 1),
			put("b", "k", "1", 2, 3),
			get("c", "k", "1", 4, 5),
			put("d", "k", "2", 6, 7),
			get("e", "k", "2", 8, 9),
			del("f", "k", 10, 11),
			missing("g", "k", 12, 13),
		}},
		{name: "concurrent writes, the second to be called wins", history: []Op{
			put("a", "k", "1", 0, 10),
			put("b", "k", "2", 1, 9),
			get("c", "k", "2", 11, 12),
		}},
		{name: "concurrent writes, the first to be called wins", history: []Op{
			put("a", "k", "1", 0, 10),
			put("b", "k", "2", 1, 9),
			get("c", "k", "1", 11, 12),
		}},
		{name: "reads during a write see old then new", history: []Op{
			put("a", "k", "1", 0, 1),
			put("b", "k", "2", 2, 10),
			get("c", "k", "1", 3, 4),
			get("d", "k", "2", 5, 6),
		}},
		{name: "reads during a write see new then old", history: []Op{
			put("a", "k", "1", 0, 1),
			put("b", "k", "2", 2, 10),
			get("c", "k", "2", 3, 4),
			get("d", "k", "1", 5, 6),
		}, violation: "a b c d"},
		{name: "overlapping writes read in either order", history: []Op{
			put("a", "k", "1", 0, 5),
			put("b", "k", "2", 3, 8),
			put("c", "k", "3", 6, 11),
			get("d", "k", "2", 7, 9),
			get("e", "k", "3", 12, 13),
		}},
		{name: "stale read", history: []Op{
			put("a", "k", "1", 0, 1),
			put("b", "k", "2", 2, 3),
			get("c", "k", "1", 4, 5),
		}, violation: "a b c"},
		{name: "read of a value never written", history: []Op{
			put("a", "k", "1", 0, 1),
			get("b", "k", "9", 2, 3),
			get("c", "k", "1", 4, 5),
		}, violation: "a b"},
		{name: "read of a value before it was written", history: []Op{
			get("a", "k", "1", 0, 1),
			put("b", "k", "1", 2, 3),
		}, violation: "a"},
		{name: "lost acknowledged write", history: []Op{
			put("a", "k", "1", 0, 1),
			missing("b", "k", 2, 3),
		}, violation: "a b"},
		{name: "lost acknowledged delete", history: []Op{
			put("a", "k", "1", 0, 1),
			del("b", "k", 2, 3),
			get("c", "k", "1", 4, 5),
		}, violation: "a b c"},
		{name: "equal timestamps overlap", history: []Op{
			put("a", "k", "1", 0, 5),
			missing("b", "k", 5, 6),
		}},

		{name: "timed-out write that took effect", history: []Op{
			put("a", "k", "1", 0, never),
			get("b", "k", "1", 2, 3),
		}},
		{name: "timed-out write that did not take effect", history: []Op{
			put("a", "k", "1", 0, never),
			missing("b", "k", 2, 3),
			missing("c", "k", 4, 5),
		}},
		{name: "timed-out write that took effect late", history: []Op{
			put("a", "k", "1", 0, never),
			put("b", "k", "2", 2, 3),
			get("c", "k", "2", 4, 5),
			get("d", "k", "1", 6, 7),
		}},
		{name: "timed-out write seen before its call", history: []Op{
			get("a", "k", "1", 0, 1),
			put("b", "k", "1", 2, never),
		}, violation: "a"},
		{name: "timed-out write takes effect only once", history: []Op{
			put("a", "k", "1", 0, never),
			get("b", "k", "1", 2, 3),
			put("c", "k", "2", 4, 5),
			get("d", "k", "1", 6, 7),
		}, violation: "a b c d"},
		{name: "two timed-out writes of one value take effect twice", history: []Op{
			put("a", "k", "1", 0, never),
			put("b", "k", "1", 1, never),
			get("c", "k", "1", 2, 3),
			put("d", "k", "2", 4, 5),
			get("e", "k", "1", 6, 7),
		}},
		{name: "timed-out delete that took effect", history: []Op{
			put("a", "k", "1", 0, 1),
			del("b", "k", 2, never),
			get("c", "k", "1", 3, 4),
			missing("d", "k", 5, 6),
		}},
		{name: "timed-out delete cannot be undone", history: []Op{
			put("a", "k", "1", 0, 1),
			del("b", "k", 2, never),
			missing("c", "k", 3, 4),
			get("d", "k", "1", 5, 6),
		}, violation: "a b c d"},
		// c's read can be explained by b or by the timed-out d. A search that
		// spends d there runs out at f, and must not conclude from that
		// that the position is hopeless with d unspent.
		{name: "timed-out delete saved for a later read", history: []Op{
			put("a", "k", "1", 1, 1),
			del("b", "k", 1, 5),
			missing("c", "k", 5, 8),
			del("d", "k", 6, never),
			put("e", "k", "1", 9, 11),
			missing("f", "k", 13, 20),
		}},
		{name: "timed-out read is ignored", history: []Op{
			put("a", "k", "1", 0, 1),
			missing("b", "k", 2, never),
			get("c", "k", "1", 3, 4),
		}},

		{name: "keys are independent", history: []Op{
			put("a", "x", "1", 0, 1),
			put("b", "y", "2", 2, 3),
			get("c", "x", "1", 4, 5),
			get("d", "y", "2", 6, 7),
		}},
		{name: "the first failing key is reported", history: []Op{
			put("a", "x", "1", 0, 1),
			get("b", "z", "9", 2, 3),
			missing("c", "y", 4, 5),
			get("d", "y", "9", 6, 7),
		}, violation: "c d"},
		{name: "witness holds what overlaps the failing read", history: []Op{
			put("a", "k", "1", 0, 1),
			put("b", "k", "2", 2, 20),
			get("c", "k", "9", 3, 4),
			put("d", "k", "3", 4, 30),
			put("e", "k", "4", 5, 6),
		}, violation: "a b d c"},
		{name: "witness with negative timestamps stops at the failing read", history: []Op{
			put("a", "k", "1", -100, -99),
			get("b", "k", "9", -90, -89),
			put("c", "k", "2", -50, -49),
			get("d", "k", "2", -40, -39),
		}, violation: "a b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The order of the slice must not matter.
			reversed := slices.Clone(tt.history)
			slices.Reverse(reversed)
			for _, history := range [][]Op{tt.history, reversed} {
				ok, witness := Check(history)
				var clients []string
				for _, op := range witness {
					clients = append(clients, op.Client)
				}
				if got := strings.Join(clients, " "); ok != (tt.violation == "") || got != tt.violation {
					t.Fatalf("Check = %v with witness %q, want witness %q", ok, got, tt.violation)
				}
			}
		})
	}
}

func TestCheckPanicsOnImpossibleHistory(t *testing.T) {
	for name, op := range map[string]Op{
		"unknown kind":       {Key: "k", Call: 0, Return: 1},
		"return before call": put("a", "k", "1", 2, 1),
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("Check did not panic")
				}
			}()
			Check([]Op{op})
		})
	}
}

func TestOpString(t *testing.T) {
	tests := []struct {
		op   Op
		want string
	}{
		{put("a", "k", "1", 0, 1), `a put "k" = "1" [0, 1]`},
		{del("a", "k", 2, NoReturn), `a delete "k" [2, no return]`},
		{get("a", "k", "1", 3, 4), `a get "k" -> "1" [3, 4]`},
		{missing("a", "k", 5, 6), `a get "k" -> not found [5, 6]`},
		{missing("a", "k", 7, NoReturn), `a get "k" [7, no return]`},
	}
	for _, tt := range tests {
		if got := tt.op.String(); got != tt.want {
			t.Errorf("String() = %s, want %s", got, tt.want)
		}
	}
}

// bruteForce decides one key's history by trying every order, with none of
// the search's shortcuts: each write that never returned may go anywhere
// after its call or be left out.
func bruteForce(ops []Op) bool {
	placed := make([]bool, len(ops))
	var from func(state value) bool
	from = func(state value) bool {
		done := true
		for i, op := range ops {
			done = done && (placed[i] || op.Return == NoReturn)
		}
		if done {
			return true
		}
	next:
		for i, op := range ops {
			if placed[i] || (op.Kind == Get && op.Return == NoReturn) {
				continue
			}
			for j, other := range ops {
				if !placed[j] && other.Return < op.Call {
					continue next
				}
			}
			if op.Kind == Get && op.after() != state {
				continue
			}
			placed[i] = true
			found := from(op.after())
			placed[i] = false
			if found {
				return true
			}
		}
		return false
	}
	return from(value{})
}

// shortestViolation is the witness Check documents for a history of one key
// that is not linearizable, found the slow way: replay the history return by
// return until brute force can no longer explain what has been seen, and put
// the read that returned then last.
func shortestViolation(history []Op) []Op {
	ops := slices.Clone(history)
	slices.SortStableFunc(ops, func(a, b Op) int { return cmp.Compare(a.Call, b.Call) })
	var returns []int64
	for _, op := range ops {
		if op.Return != NoReturn {
			returns = append(returns, op.Return)
		}
	}
	slices.Sort(returns)
	for _, now := range returns {
		var called, seen []Op
		for _, op := range ops {
			if op.Call > now {
				break
			}
			called = append(called, op)
			if op.Return > now {
				op.Return = NoReturn
			}
			seen = append(seen, op)
		}
		if !bruteForce(seen) {
			// The witness keeps the returns as recorded, and must be a
			// violation that way too.
			if bruteForce(called) {
				panic("cutting the history made it harder to explain")
			}
			i := slices.IndexFunc(called, func(op Op) bool { return op.Kind == Get && op.Return == now })
			read := called[i]
			return append(slices.Delete(called, i, i+1), read)
		}
	}
	return nil
}

// TestCheckMatchesBruteForce compares Check with bruteForce on small random
// histories of one key. Two values and many overlaps make reads that several
// writes could explain, which is where the search's shortcuts apply.
func TestCheckMatchesBruteForce(t *testing.T) {
	verdicts := make(map[bool]int)
	for seed := range int64(20000) {
		rng := rand.New(rand.NewPCG(uint64(seed), 0))
		history := make([]Op, 2+rng.IntN(6))
		for i := range history {
			client := fmt.Sprint(i)
			call := rng.Int64N(12) - 6 // times may be negative
			ret := call + rng.Int64N(6)
			if rng.IntN(4) == 0 {
				ret = NoReturn
			}
			v := fmt.Sprint(rng.IntN(2))
			switch rng.IntN(6) {
			case 0, 1:
				history[i] = put(client, "k", v, call, ret)
			case 2:
				history[i] = del(client, "k", call, ret)
			case 3:
				history[i] = missing(client, "k", call, ret)
			default:
				history[i] = get(client, "k", v, call, ret)
			}
		}
		want := bruteForce(history)
		ok, witness := Check(history)
		if ok != want {
			t.Fatalf("seed %d: Check = %v, brute force says %v:\n%v", seed, ok, want, history)
		}
		if !ok {
			if shortest := shortestViolation(history); !slices.Equal(witness, shortest) {
				t.Fatalf("seed %d: witness\n%v\nwant\n%v", seed, witness, shortest)
			}
		}
		verdicts[ok]++
	}
	if verdicts[true] < 1000 || verdicts[false] < 1000 {
		t.Fatalf("verdicts %v: the generator should produce plenty of both", verdicts)
	}
}

// randomRun returns a linearizable history of n operations on one key, with
// about eight in flight at once. One in every lostOneIn never returns. Puts
// write values distinct values, or each its own if values is 0.
func randomRun(seed int64, n, lostOneIn, values int) []Op {
	rng := rand.New(rand.NewPCG(uint64(seed), 0))
	history := make([]Op, n)
	instant := make([]int64, n) // when each operation takes effect
	order := make([]int, n)
	for i := range history {
		call := int64(10*i) + rng.Int64N(10)
		took := 1 + rng.Int64N(150)
		history[i] = Op{Client: fmt.Sprint(i), Key: "k", Call: call, Return: call + took}
		instant[i] = call + rng.Int64N(took+1)
		order[i] = i
		switch rng.IntN(5) {
		case 0, 1:
			v := i
			if values > 0 {
				v = rng.IntN(values)
			}
			history[i].Kind, history[i].Input = Put, fmt.Sprint(v)
		case 2:
			history[i].Kind = Delete
		default:
			history[i].Kind = Get
		}
		if rng.IntN(lostOneIn) == 0 {
			history[i].Return = NoReturn
			instant[i] = call + rng.Int64N(1000)
		}
	}
	slices.SortFunc(order, func(a, b int) int { return int(instant[a] - instant[b]) })
	var state value
	for _, i := range order {
		if op := &history[i]; op.Kind == Get {
			op.Found, op.Output = state.found, state.data
		} else {
			state = op.after()
		}
	}
	return history
}

// TestCheckLongHistories runs histories of a few hundred operations on one
// key, both as recorded and with one late read altered, which makes the
// search try everything before giving up. A search that remembered nothing
// would not finish, and with many lost writes of repeated values neither
// would one that only recognized a position reached with exactly the same
// writes used.
func TestCheckLongHistories(t *testing.T) {
	for _, tt := range []struct {
		name              string
		lostOneIn, values int
	}{
		{name: "distinct values, few lost", lostOneIn: 20},
		{name: "two values, many lost", lostOneIn: 3, values: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for seed := range int64(3) {
				history := randomRun(seed, 300, tt.lostOneIn, tt.values)
				if ok, witness := Check(history); !ok {
					t.Fatalf("seed %d: rejected a linearizable history:\n%v", seed, witness)
				}
				late := len(history) - 1
				for late >= 0 && (history[late].Kind != Get || history[late].Return == NoReturn) {
					late--
				}
				if late < 0 {
					t.Fatalf("seed %d: no read returned", seed)
				}
				history[late].Found, history[late].Output = true, "never written"
				ok, witness := Check(history)
				if ok {
					t.Fatalf("seed %d: accepted a read of a value never written", seed)
				}
				if last := witness[len(witness)-1]; last.Output != "never written" {
					t.Fatalf("seed %d: witness ends with %v, want the altered read", seed, last)
				}
			}
		})
	}
}
