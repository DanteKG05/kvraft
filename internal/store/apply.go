package store

// This file holds the raft.StateMachine side of Store (DECISIONS.md D013).

// Apply executes the committed command at log index index, implementing
// raft.StateMachine. Raft calls it once per committed entry, in log order.
//
//   - An index at or below LastApplied has already been applied (or is the
//     index-0 sentinel, which is never applied). Apply logs an error and
//     changes nothing, so a command is never executed twice.
//   - An index more than one past LastApplied means a committed entry never
//     reached the store, which breaks the raft.StateMachine contract and
//     leaves this replica behind the others. Apply logs an error and then
//     handles the command as usual; it cannot recover the missing entry.
//   - An empty command is a Raft no-op, from an election or a read barrier
//     (§8, DECISIONS.md D018, D021): nothing is executed, nothing is
//     logged, and index becomes LastApplied, so that LastApplied keeps
//     matching Raft's own lastApplied and the gap check below stays
//     meaningful.
//   - A command DecodeCommand rejects is logged and skipped, and index
//     becomes LastApplied (see "Malformed commands" in the package doc).
//   - A request (EncodeRequest) whose ID is not higher than the last one
//     executed for its client is a duplicate: nothing is executed and index
//     becomes LastApplied (see "Client requests" in the package doc).
//   - Otherwise the put or delete is executed and index becomes LastApplied.
//
// Apply does not retain command.
func (s *Store) Apply(index int, command []byte) {
	// Decode before locking: it only reads command and copies out of it.
	// An empty command is not an error here (see above), only in
	// DecodeCommand, whose input is a client command.
	var (
		c   Command
		err error
	)
	noop := len(command) == 0
	if !noop {
		c, err = DecodeCommand(command)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.lastApplied {
		s.logger.Error("apply out of order, ignored",
			"index", index, "last_applied", s.lastApplied)
		return
	}
	if index != s.lastApplied+1 {
		s.logger.Error("apply skipped committed entries",
			"index", index, "last_applied", s.lastApplied)
	}
	s.lastApplied = index
	if noop {
		return
	}
	if err != nil {
		s.logger.Error("skipping malformed command",
			"index", index, "len", len(command), "err", err)
		return
	}
	if c.ClientID != "" {
		if last, ok := s.sessions[c.ClientID]; ok && c.RequestID <= last {
			// Expected whenever a client retries, so not worth more than debug.
			s.logger.Debug("skipping a request already applied or superseded",
				"index", index, "client", c.ClientID, "request", c.RequestID, "last_request", last)
			return
		}
		s.sessions[c.ClientID] = c.RequestID
	}
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
	case OpDelete:
		delete(s.data, c.Key)
	default:
		// Only a programming error gets here: DecodeCommand accepted an op
		// this switch does not handle.
		s.logger.Error("decoded op has no Apply case, skipped",
			"index", index, "op", c.Op)
	}
}

// LastApplied returns the index of the last command Apply accepted
// (executed, or skipped as a no-op, a duplicate request or malformed), or 0
// if there has been none. Snapshots (M5) use it to know which prefix of the
// log the store reflects.
func (s *Store) LastApplied() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastApplied
}
