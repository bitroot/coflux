package pool

import (
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

// registerStream has the process register a stream with an idle timeout,
// which the engine gives the index 3.
func registerStream(t *testing.T, f *poolFixture, x *workertest.Executor, timeoutMs int) {
	t.Helper()
	f.handler.answer("StreamRegister", func([]any) (any, error) {
		return &adapter.StreamRegisterResult{ID: "R1:1_3", Index: 3, Head: -1}, nil
	})
	params := map[string]any{"execution_id": "R1:1:1", "position": 0}
	if timeoutMs > 0 {
		params["timeout_ms"] = timeoutMs
	}
	x.Call(t, "stream_register", params)
}

func appendItem(x *workertest.Executor, sequence int) {
	x.Send("stream_append", map[string]any{
		"execution_id": "R1:1:1", "index": 3, "sequence": sequence,
		"value": map[string]any{"type": "inline", "format": "json", "value": sequence},
	})
}

// expectTimedOut checks the stream was closed with the engine for timing
// out, and the producer told to stop.
func expectTimedOut(t *testing.T, f *poolFixture, x *workertest.Executor) {
	t.Helper()
	closed := f.handler.next(t, "StreamClose")
	if closed[0] != "R1:1:1" || closed[1] != 3 || closed[2].(*adapter.StreamCloseError) != nil || *closed[3].(*string) != "timeout" {
		t.Fatalf("expected a close for timing out, got %v", closed)
	}
	forced := x.Expect(t, "stream_force_close")
	assertJSON(t, forced.Params, `{"execution_id":"R1:1:1","index":3,"reason":"timeout"}`)
}

// expectStillOpen checks the stream hasn't been closed.
func expectStillOpen(t *testing.T, f *poolFixture) {
	t.Helper()
	if n := f.handler.count("StreamClose"); n != 0 {
		t.Fatalf("expected the stream to be open, but it was closed %d times", n)
	}
}

// The countdown starts from the registration, under the index the engine
// gave the stream, which is what the producer's later messages carry.
func TestStreamIdleForItsTimeoutIsClosed(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)
	registerStream(t, f, x, 100)

	f.clock.Advance(99 * time.Millisecond)
	expectStillOpen(t, f)
	f.clock.Advance(time.Millisecond)
	expectTimedOut(t, f, x)
}

func TestStreamWithoutATimeoutIsNeverClosedForIdling(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)
	registerStream(t, f, x, 0)

	if n := f.clock.Pending(); n != 0 {
		t.Fatalf("expected no countdown, got %d", n)
	}
}

func TestAppendRestartsTheCountdown(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)
	registerStream(t, f, x, 100)

	f.clock.Advance(60 * time.Millisecond)
	appendItem(x, 0)
	f.handler.next(t, "StreamAppend")
	f.clock.Advance(60 * time.Millisecond)
	expectStillOpen(t, f)
	f.clock.Advance(40 * time.Millisecond)
	expectTimedOut(t, f, x)
}

// While the engine has the countdown paused (every consumer is suspended
// waiting on the stream), the producer isn't idle, however long it is;
// resumed, it gets a whole window.
func TestPausedCountdownWaitsForTheEngineToResumeIt(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)
	registerStream(t, f, x, 100)

	f.clock.Advance(60 * time.Millisecond)
	f.pool.SetStreamTimerPaused("R1:1:1", 3, true)
	f.clock.Advance(time.Hour)
	// An append while paused doesn't start it again.
	appendItem(x, 0)
	f.handler.next(t, "StreamAppend")
	f.clock.Advance(time.Hour)
	expectStillOpen(t, f)

	f.pool.SetStreamTimerPaused("R1:1:1", 3, false)
	f.clock.Advance(99 * time.Millisecond)
	expectStillOpen(t, f)
	f.clock.Advance(time.Millisecond)
	expectTimedOut(t, f, x)
}

// A stream the producer closes has no countdown left to fire.
func TestClosedStreamIsNotTimedOut(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)
	registerStream(t, f, x, 100)

	x.Send("stream_close", map[string]any{"execution_id": "R1:1:1", "index": 3})
	f.handler.next(t, "StreamClose")
	f.clock.Advance(time.Hour)
	if n := f.handler.count("StreamClose"); n != 1 {
		t.Fatalf("expected only the producer's close, got %d", n)
	}
}

// When the execution ends its streams' countdowns go with it: the engine
// closes what's still open itself.
func TestEndedExecutionsStreamsAreNotTimedOut(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)
	registerStream(t, f, x, 100)

	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1"})
	x.Exit()
	f.handler.next(t, "NotifyTerminated")
	if n := f.clock.Pending(); n != 0 {
		t.Fatalf("expected no countdown left, got %d", n)
	}
}
