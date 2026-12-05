package raft

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// TestReadBarrierOnALeader checks that on a single-node cluster the barrier
// is one empty entry that has been applied by the time it returns, after
// every command proposed before it.
func TestReadBarrierOnALeader(t *testing.T) {
	sm := &recordingSM{}
	n := startSingleNodeLeader(t, sm)
	n.Propose([]byte("a")) // index 2, after the leader's no-op

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.ReadBarrier(ctx); err != nil {
		t.Fatalf("ReadBarrier: %v", err)
	}
	indices, cmds := sm.applied()
	if want := []int{1, 2, 3}; !slices.Equal(indices, want) {
		t.Errorf("applied indices = %v, want %v", indices, want)
	}
	if want := []string{"", "a", ""}; !slices.Equal(cmds, want) {
		t.Errorf("applied commands = %q, want %q", cmds, want)
	}
}

// TestReadBarrierWaitsForApply checks that a committed barrier is not
// enough: it returns only once the entries before it have been applied.
func TestReadBarrierWaitsForApply(t *testing.T) {
	sm := &recordingSM{block: make(chan struct{}), entered: make(chan struct{}, 8)}
	n := startSingleNodeLeader(t, sm)
	t.Cleanup(func() { close(sm.block) })
	<-sm.entered // the no-op is stuck in Apply

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := n.ReadBarrier(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("ReadBarrier = %v, want context.DeadlineExceeded", err)
	}
	if s := n.Status(); s.CommitIndex != 2 {
		t.Errorf("CommitIndex = %d, want 2: the barrier committed, but was not applied", s.CommitIndex)
	}
}

// TestReadBarrierRefused checks the nodes that cannot take a barrier, one
// that is not a running leader and a leader that cannot save the entry: they
// say so and add nothing to their log.
func TestReadBarrierRefused(t *testing.T) {
	tests := []struct {
		name string
		node func(t *testing.T) *Node
	}{
		{"follower", func(t *testing.T) *Node {
			n, _ := newTimedNode(t, []string{"n2", "n3"}, &scriptedTransport{vote: grantAll}, &MemoryPersister{})
			return n
		}},
		{"leader that cannot save the entry", func(t *testing.T) *Node {
			p := &recordingPersister{}
			tr := &scriptedTransport{vote: grantAll, appendEntries: acceptAll}
			n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
			fire(t, n, clock)
			n.WaitForRPCs()
			if s := n.Status(); s.Role != Leader {
				t.Fatalf("Status = %+v, want a leader", s)
			}
			p.failLog = errors.New("disk full")
			return n
		}},
		{"stopped leader", func(t *testing.T) *Node {
			n := startSingleNodeLeader(t, &recordingSM{})
			n.Stop()
			return n
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := tt.node(t)
			before := n.Status().LastLogIndex
			if err := n.ReadBarrier(context.Background()); !errors.Is(err, ErrNotLeader) {
				t.Errorf("ReadBarrier = %v, want ErrNotLeader", err)
			}
			if got := n.Status().LastLogIndex; got != before {
				t.Errorf("LastLogIndex = %d, want %d", got, before)
			}
		})
	}
}
