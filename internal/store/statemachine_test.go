package store_test

import (
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

// *store.Store is the state machine Raft replicates (DECISIONS.md D004).
// The check lives in an external test package so that package store itself
// never imports raft.
var _ raft.StateMachine = (*store.Store)(nil)
