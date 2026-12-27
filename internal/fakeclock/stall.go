package fakeclock

import (
	"sync"
	"time"
)

// Stallable is one process's view of a Clock, which a test can freeze: a
// process that is paused, as by a long garbage collection or a suspended
// virtual machine, while the rest of the cluster carries on.
//
// Why: a leader that hears nothing from a majority for an election timeout
// steps down (CheckQuorum, DECISIONS.md D041), so a leader that is cut off
// does not stay leader while the clock moves. The case "a leader that has
// been replaced and does not know it yet" still happens, to a leader whose
// process does not run, and a test that wants it needs a leader whose timers
// do not fire.
//
// While stalled, Now keeps returning the time of the Stall call, and a
// callback that comes due is held instead of run. Resume lets Now follow the
// clock again and runs the held callbacks, in the order they came due, as a
// process that wakes up finds its timers expired. Everything else about the
// process, such as the RPC handlers a test calls on it, keeps working.
//
// A Stallable has the methods of raft.Clock, like Clock, and does not import
// package raft. Resume runs the held callbacks before anything else of the
// process runs, so a leader that is resumed after being replaced finds its
// heartbeat timer expired, checks for a majority's replies, and steps down
// (D041) before any RPC from the new leader reaches it; a test that wants the
// RPCs to arrive first leaves the process stalled. A callback that comes due
// while Resume is still replaying may run before the held ones that are left.
//
// A Stallable is safe for concurrent use.
type Stallable struct {
	clock *Clock

	mu      sync.Mutex
	stalled bool
	frozen  time.Time
	held    []func()
}

// NewStallable returns a Stallable that follows c until it is stalled.
func NewStallable(c *Clock) *Stallable {
	return &Stallable{clock: c}
}

// Now returns the clock's time, or the time the process stalled at.
func (s *Stallable) Now() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stalled {
		return s.frozen
	}
	return s.clock.Now()
}

// AfterFunc schedules f like Clock.AfterFunc, d after the clock's current
// time. If the process is stalled when the callback is due, it runs at
// Resume instead. Calling stop before then cancels it; once it is held,
// stop reports false, as it does for a timer that has fired.
func (s *Stallable) AfterFunc(d time.Duration, f func()) (stop func() bool) {
	return s.clock.AfterFunc(d, func() {
		s.mu.Lock()
		if s.stalled {
			s.held = append(s.held, f)
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		f()
	})
}

// Stall freezes the process at the clock's current time. Stalling a stalled
// process changes nothing.
func (s *Stallable) Stall() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stalled {
		return
	}
	s.stalled = true
	s.frozen = s.clock.Now()
}

// Resume ends a stall and runs the callbacks that came due during it, on the
// calling goroutine. A callback may stall the process again, which holds
// the ones after it. Resuming a process that is not stalled does nothing.
func (s *Stallable) Resume() {
	s.mu.Lock()
	if !s.stalled {
		s.mu.Unlock()
		return
	}
	s.stalled = false
	for len(s.held) > 0 && !s.stalled {
		f := s.held[0]
		s.held = s.held[1:]
		s.mu.Unlock()
		f()
		s.mu.Lock()
	}
	s.mu.Unlock()
}
