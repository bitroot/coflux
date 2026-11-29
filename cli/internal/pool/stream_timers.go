// Worker-side idle-timeout enforcement for producer streams.
//
// Each registered stream with a configured ``timeout_ms`` gets a
// ``time.Timer`` that resets on every ``stream_append`` and clears on
// ``stream_close`` (or when the producer execution ends). When the
// timer fires, the owning pool reports a close with reason="timeout"
// to the engine and tells the adapter to stop producing via a
// ``stream_force_close`` notification.
//
// The timer lives in the CLI (rather than the engine) so the check is
// local to the process producing the stream, without an engine
// round-trip. Server-side we just record the outcome.

package pool

import (
	"sync"
	"time"
)

type streamKey struct {
	executionID string
	index       int
}

// timer is the part of *time.Timer the registry uses.
type timer interface {
	Stop() bool
	Reset(d time.Duration) bool
}

// streamTimer is one active idle-timeout for a single stream.
type streamTimer struct {
	timeout time.Duration
	timer   timer
	// paused while every consumer of this stream is suspended waiting on
	// it. Their nap is not the producer being idle — the mirror of the
	// rule that a suspended producer's own pause doesn't count — and
	// without this a lockstep producer would be timed out by the very
	// consumers waiting for it.
	paused bool
}

// streamTimers is a concurrency-safe registry of active stream timers
// for a pool. All mutations take the lock; the underlying timer
// callback runs on its own goroutine (scheduled by time.AfterFunc),
// so it must not hold the lock while invoking fireFn.
type streamTimers struct {
	mu     sync.Mutex
	timers map[streamKey]*streamTimer
	fireFn func(key streamKey)

	// afterFunc starts a countdown, as time.AfterFunc does. Tests replace
	// it to run the countdowns on a clock they control.
	afterFunc func(d time.Duration, f func()) timer
}

func newStreamTimers(fireFn func(key streamKey)) *streamTimers {
	return &streamTimers{
		timers: make(map[streamKey]*streamTimer),
		fireFn: fireFn,
		afterFunc: func(d time.Duration, f func()) timer {
			return time.AfterFunc(d, f)
		},
	}
}

// Register starts a new idle-timeout timer for the given stream.
// “timeoutMs“ <= 0 is a no-op (no timeout configured). Safe to call
// even if a timer already exists for the key — the existing one is
// stopped first (defensive; the adapter shouldn't double-register).
func (s *streamTimers) Register(key streamKey, timeoutMs int) {
	if timeoutMs <= 0 {
		return
	}
	d := time.Duration(timeoutMs) * time.Millisecond

	s.mu.Lock()
	if existing, ok := s.timers[key]; ok {
		existing.timer.Stop()
	}
	st := &streamTimer{timeout: d}
	st.timer = s.afterFunc(d, func() { s.fire(key) })
	s.timers[key] = st
	s.mu.Unlock()
}

// SetPaused stops or restarts a stream's countdown. Pausing leaves the
// entry in place so a later append or close still finds it; resuming
// starts a fresh full-length window rather than resuming a partial one,
// which is the same thing a resumed producer gets.
//
// The timer is stopped and reset under the lock, as it is in Reset, so a
// pause can't interleave with an append's reset and leave a paused stream
// counting down. Stop and Reset never wait on the callback, so holding
// the lock across them can't deadlock with fire.
func (s *streamTimers) SetPaused(key streamKey, paused bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.timers[key]
	if !ok {
		return
	}
	st.paused = paused
	st.timer.Stop()
	if !paused {
		st.timer.Reset(st.timeout)
	}
}

// Reset restarts the countdown for a stream. No-op if no timer was
// registered (stream has no timeout configured, or was already
// cleared), or while it is paused.
func (s *streamTimers) Reset(key streamKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.timers[key]
	if !ok || st.paused {
		return
	}
	// time.Timer.Reset is safe to call on a timer that has already
	// stopped; we pre-stop to avoid the rare race where the timer
	// fires between Stop() and Reset() — Reset alone would schedule a
	// second fire.
	st.timer.Stop()
	st.timer.Reset(st.timeout)
}

// Clear stops and removes the timer for a stream. Returns true if a
// timer existed. Safe to call from the timer callback (fire already
// removed the entry before invoking fireFn).
func (s *streamTimers) Clear(key streamKey) bool {
	s.mu.Lock()
	st, ok := s.timers[key]
	if ok {
		delete(s.timers, key)
	}
	s.mu.Unlock()
	if !ok {
		return false
	}
	st.timer.Stop()
	return true
}

// ClearExecution removes every timer owned by the given execution.
// Used on execution end to drop any lingering timers in bulk.
func (s *streamTimers) ClearExecution(executionID string) {
	s.mu.Lock()
	toStop := make([]*streamTimer, 0)
	for k, st := range s.timers {
		if k.executionID == executionID {
			toStop = append(toStop, st)
			delete(s.timers, k)
		}
	}
	s.mu.Unlock()
	for _, st := range toStop {
		st.timer.Stop()
	}
}

// fire is invoked by time.AfterFunc when the timeout elapses. Removes
// the entry before invoking the callback, so any Clear/Reset arriving
// from a concurrent close/append is harmless.
func (s *streamTimers) fire(key streamKey) {
	s.mu.Lock()
	_, ok := s.timers[key]
	if ok {
		delete(s.timers, key)
	}
	s.mu.Unlock()
	if !ok {
		// Cleared before we fired — nothing to do.
		return
	}
	s.fireFn(key)
}
