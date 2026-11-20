package raft

// This file exports internals to the external raft_test package, which
// holds the multi-node tests that use internal/transport (DECISIONS.md
// D006). It is compiled only into the test binary.

// WaitForRPCs blocks until every RPC goroutine n has started so far has
// finished, including the processing of its reply. Tests call it after
// advancing a fake clock, once the elections that the clock started have
// sent all their RPCs, to know the cluster has settled before they look
// at it.
func (n *Node) WaitForRPCs() { n.wg.Wait() }
