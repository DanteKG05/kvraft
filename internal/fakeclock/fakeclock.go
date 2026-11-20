// Package fakeclock provides a clock that only moves when a test moves it.
//
// Why: Raft's election timeouts are what decide which node becomes leader
// and when. Tests that wait on the wall clock are slow and flaky, and they
// cannot set up an exact interleaving such as a split vote. A Clock lets a
// test advance time step by step and run each timer callback at a known
// point.
//
// Clock has the methods of raft.Clock but does not import package raft, so
// that raft's own in-package tests can use it without an import cycle.
package fakeclock

import (
	"fmt"
	"sync"
	"time"
)

// Clock is a manually advanced clock. Callbacks scheduled with AfterFunc
// run when Advance or AdvanceToNext moves the clock to or past their
// deadline, synchronously, on the goroutine that called Advance. Nothing
// happens between calls to Advance, which is what makes tests
// deterministic.
//
// A Clock is safe for concurrent use, except that Advance and
// AdvanceToNext must not be called concurrently with each other. Callbacks
// may call any method except Advance and AdvanceToNext.
type Clock struct {
	mu  sync.Mutex
	now time.Time
	// seq numbers timers in the order they were scheduled, so timers with
	// the same deadline run in that order.
	seq    uint64
	timers []*timer // pending timers, in no particular order
}

type timer struct {
	when time.Time
	seq  uint64
	f    func()
}

// New returns a Clock whose Now is start.
func New(start time.Time) *Clock {
	return &Clock{now: start}
}

// Now returns the clock's current time. While a callback runs, Now is that
// callback's deadline.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// AfterFunc schedules f to run once the clock reaches Now()+d, like
// time.AfterFunc. A d of zero or less makes f due immediately, but it still
// runs only on the next Advance or AdvanceToNext.
//
// Calling stop cancels f if it has not run yet and reports whether it did
// cancel it, like (*time.Timer).Stop.
func (c *Clock) AfterFunc(d time.Duration, f func()) (stop func() bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	t := &timer{when: c.now.Add(d), seq: c.seq, f: f}
	c.timers = append(c.timers, t)
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.remove(t)
	}
}

// Advance moves the clock forward by d. Every callback whose deadline is
// at or before the new time runs, in deadline order (ties in the order
// they were scheduled), including callbacks scheduled by earlier callbacks
// during this Advance. It panics if d is negative.
func (c *Clock) Advance(d time.Duration) {
	if d < 0 {
		panic(fmt.Sprintf("fakeclock: Advance(%v) with a negative duration", d))
	}
	c.mu.Lock()
	target := c.now.Add(d)
	c.mu.Unlock()
	c.runUntil(target)
}

// Next returns the deadline of the earliest pending callback, or false if
// none is pending.
func (c *Clock) Next() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t := c.earliest(); t != nil {
		return t.when, true
	}
	return time.Time{}, false
}

// AdvanceToNext moves the clock to the earliest pending deadline, or leaves
// it where it is if that deadline has already passed, and runs every
// callback due at that time. It reports false, and does nothing, if no
// callback is pending.
func (c *Clock) AdvanceToNext() bool {
	c.mu.Lock()
	t := c.earliest()
	if t == nil {
		c.mu.Unlock()
		return false
	}
	target := c.now
	if t.when.After(target) {
		target = t.when
	}
	c.mu.Unlock()
	c.runUntil(target)
	return true
}

// runUntil runs due callbacks one at a time, without holding c.mu, so that
// a callback can schedule or stop timers.
func (c *Clock) runUntil(target time.Time) {
	for {
		c.mu.Lock()
		t := c.earliest()
		if t == nil || t.when.After(target) {
			if target.After(c.now) {
				c.now = target
			}
			c.mu.Unlock()
			return
		}
		c.remove(t)
		if t.when.After(c.now) {
			c.now = t.when
		}
		c.mu.Unlock()
		t.f()
	}
}

// earliest returns the pending timer that runs first, or nil. The caller
// must hold c.mu.
func (c *Clock) earliest() *timer {
	var first *timer
	for _, t := range c.timers {
		if first == nil || t.when.Before(first.when) || (t.when.Equal(first.when) && t.seq < first.seq) {
			first = t
		}
	}
	return first
}

// remove deletes t from the pending timers and reports whether it was
// there. The caller must hold c.mu.
func (c *Clock) remove(t *timer) bool {
	for i, p := range c.timers {
		if p == t {
			c.timers = append(c.timers[:i], c.timers[i+1:]...)
			return true
		}
	}
	return false
}
