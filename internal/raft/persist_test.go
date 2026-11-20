package raft

import "testing"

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
