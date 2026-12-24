package worker

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/version"
)

// A result that comes in while the worker is disconnected is kept, and
// delivered on the next connection, before the termination.
func TestResultCompletedWhileDisconnectedIsDeliveredAfterReconnecting(t *testing.T) {
	h := newHarness(t)
	h.holdReconnects()
	h.start()
	x := h.execute("R1:1:1")

	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.disconnected()
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1", "result": inline("done")})
	x.Exit()
	h.finished(2)

	h.reconnect()
	result := h.engine.Expect(t, "put_result")
	terminated := h.engine.Expect(t, "notify_terminated")
	if result.Conn != 2 || len(h.engine.Frames("put_result")) != 1 {
		t.Fatalf("expected the result once, on the second connection, got it on connection %d", result.Conn)
	}
	jsonEqual(t, "result", result.Params, []any{"R1:1:1", []any{"raw", "done", []any{}}})
	jsonEqual(t, "termination", terminated.Params, []any{[]any{"R1:1:1"}})
	if terminated.Seq < result.Seq {
		t.Error("the termination overtook the result")
	}
}

func TestErrorCompletedWhileDisconnectedIsDeliveredAfterReconnecting(t *testing.T) {
	h := newHarness(t)
	h.holdReconnects()
	h.start()
	x := h.execute("R1:1:1")

	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.disconnected()
	x.Send("execution_error", map[string]any{
		"execution_id": "R1:1:1",
		"error":        map[string]any{"type": "builtins.ValueError", "message": "bad", "traceback": ""},
	})
	x.Exit()
	h.finished(2)

	h.reconnect()
	failed := h.engine.Expect(t, "put_error")
	h.engine.Expect(t, "notify_terminated")
	if failed.Conn != 2 {
		t.Fatalf("expected the error on the second connection, got it on connection %d", failed.Conn)
	}
	jsonEqual(t, "error", failed.Params, []any{"R1:1:1", []any{"builtins.ValueError", "bad", []any{}}})
}

// The result stays buffered after it's written, as a write isn't delivery:
// each connection on which the engine still lists the execution is sent it
// again, and the engine keeps the first.
func TestResultIsSentAgainWhileTheEngineStillListsTheExecution(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.execute("R1:1:1")
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1", "result": inline(1)})
	x.Exit()
	h.engine.Expect(t, "put_result")
	h.engine.Expect(t, "notify_terminated")

	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.engine.WaitConnections(t, 2)
	again := h.engine.Expect(t, "put_result")
	h.engine.Expect(t, "notify_terminated")
	if again.Conn != 2 {
		t.Fatalf("expected the result again on the second connection, got connection %d", again.Conn)
	}

	// Once the engine no longer lists it, it's forgotten. Commands are
	// handled in order, so anything sent about it would come before the
	// next execution starts.
	h.engine.Greet()
	h.engine.Drop()
	h.engine.WaitConnections(t, 3)
	h.execute("R2:1:1")
	h.engine.Expect(t, "started")
	for _, f := range h.engine.Frames("put_result") {
		if f.Conn == 3 {
			t.Fatalf("a result the engine stopped listing was sent again: %v", f.Raw)
		}
	}
}

// An execution still running that the engine doesn't list when the worker
// reconnects has finished as far as the engine is concerned, so its
// process is stopped, and nothing more is said about it.
func TestExecutionTheEngineNoLongerListsIsStopped(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.execute("R1:1:1")

	h.engine.Greet()
	h.engine.Drop()
	h.engine.WaitConnections(t, 2)
	x.WaitStopped(t)
	h.finished(2)

	for _, request := range []string{"put_result", "put_error", "notify_terminated"} {
		if sent := h.engine.Frames(request); len(sent) != 0 {
			t.Errorf("expected no %s for a forgotten execution, got %v", request, sent)
		}
	}
}

// An execution the engine still lists carries on across the reconnect.
func TestExecutionTheEngineStillListsCarriesOn(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.execute("R1:1:1")

	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.engine.WaitConnections(t, 2)
	h.engine.Expect(t, "declare_targets")

	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1", "result": inline(1)})
	x.Exit()
	if result := h.engine.Expect(t, "put_result"); result.Conn != 2 {
		t.Fatalf("expected the result on the second connection, got connection %d", result.Conn)
	}
}

// Turned away, the worker says why once, and keeps trying, leaving longer
// between attempts each time, until it's let in.
func TestRefusedConnectionIsTriedAgainLessOften(t *testing.T) {
	h := newHarness(t)
	h.start()

	h.engine.Refuse(http.StatusForbidden, "suspended")
	h.engine.Drop()
	h.disconnected()
	var waits []time.Duration
	for range 4 {
		waits = append(waits, h.disconnected())
	}
	// Each wait is the base for the attempt, plus up to half again, and
	// the base doubles from what it was after the connection was lost.
	base := 4 * time.Second
	for i, wait := range waits {
		if wait < base || wait > base+base/2 {
			t.Errorf("wait %d is %v, expected between %v and %v", i, wait, base, base+base/2)
		}
		base *= 2
	}
	if n := strings.Count(h.logs.String(), "the engine refused the connection, and will be tried again"); n != 1 {
		t.Errorf("expected the refusal to be reported once, got %d times:\n%s", n, h.logs.String())
	}
	if !strings.Contains(h.logs.String(), "reason=suspended") {
		t.Errorf("expected the reason to be given:\n%s", h.logs.String())
	}

	h.engine.Accept()
	h.engine.WaitConnections(t, 2)
	h.engine.Expect(t, "declare_targets")
}

// Closing the connection because too many workers are connected is a
// refusal too.
func TestConnectionClosedForALimitIsARefusal(t *testing.T) {
	h := newHarness(t)
	h.start()

	h.engine.CloseWith(1008, "limit_exceeded")
	h.disconnected()
	if !strings.Contains(h.logs.String(), "reason=limit_exceeded") {
		t.Errorf("expected the limit to be given as the reason:\n%s", h.logs.String())
	}
	h.engine.WaitConnections(t, 2)
}

// A worker whose session the engine doesn't know gives up rather than
// trying again.
func TestInvalidSessionStopsTheWorker(t *testing.T) {
	h := newHarness(t)
	h.start()

	h.engine.CloseWith(1008, "session_invalid")
	err := h.exited()
	if err == nil || !strings.Contains(err.Error(), "session_invalid") {
		t.Fatalf("expected the worker to stop for the invalid session, got %v", err)
	}
	if n := h.engine.Connections(); n != 1 {
		t.Errorf("expected no attempt to reconnect, got %d connections", n)
	}
}

func TestVersionMismatchOnConnectingStopsTheWorker(t *testing.T) {
	h := newHarness(t)
	h.engine.RefuseWith(http.StatusConflict, `{"error":"version_mismatch","details":{"engine":"0.99.0","expected":"0.98"}}`)
	h.startRun()

	var mismatch *version.VersionMismatchError
	if err := h.exited(); !errors.As(err, &mismatch) || mismatch.EngineVersion != "0.99.0" {
		t.Fatalf("expected a version mismatch naming the engine's version, got %v", err)
	}
}

// A connection that can't be made at all (the engine is down) is retried
// with a growing wait, which starts again once a connection is made.
func TestEngineThatCantBeReachedIsTriedAgainWithAGrowingWait(t *testing.T) {
	h := newHarness(t)
	h.start()

	h.engine.RefuseWith(http.StatusServiceUnavailable, "")
	h.engine.Drop()
	first := h.disconnected()
	second := h.disconnected()
	third := h.disconnected()
	if first < 2*time.Second || first > 3*time.Second {
		t.Errorf("first wait after losing a connection is %v", first)
	}
	if second < 4*time.Second || third < 8*time.Second {
		t.Errorf("waits didn't grow: %v, %v, %v", first, second, third)
	}
	if strings.Contains(h.logs.String(), "refused") {
		t.Errorf("an engine that fails isn't one that refuses:\n%s", h.logs.String())
	}
	h.engine.Accept()
	h.engine.WaitConnections(t, 2)
}

// Nor does it when it's refused for that before it has a connection.
func TestInvalidSessionRefusedStopsTheWorker(t *testing.T) {
	h := newHarness(t)
	h.start()

	h.engine.Refuse(http.StatusUnauthorized, "session_invalid")
	h.engine.Drop()
	err := h.exited()
	if err == nil || !strings.Contains(err.Error(), "session_invalid") {
		t.Fatalf("expected the worker to stop for the invalid session, got %v", err)
	}
}

// A process that's asked to be suspended waits to be stopped, so the engine
// has to hear of it, whether the connection was lost after it was asked or
// before.
func TestSuspendLostWithTheConnectionIsSentAgain(t *testing.T) {
	for _, during := range []bool{false, true} {
		h := newHarness(t)
		h.holdReconnects()
		h.start()
		x := h.execute("R1:1:1")
		h.engine.Greet("R1:1:1")
		params := map[string]any{"execution_id": "R1:1:1", "execute_after": 1000}
		if during {
			h.engine.Drop()
			h.disconnected()
		}
		if response := x.Call(t, "suspend", params); response.Error != nil {
			t.Fatalf("suspend: %s", response.Raw)
		}
		if !during {
			h.engine.Expect(t, "suspend")
			h.engine.Drop()
			h.disconnected()
		}
		h.reconnect()
		again := h.engine.Expect(t, "suspend")
		if again.Conn != 2 {
			t.Errorf("sent on connection %d", again.Conn)
		}
		jsonEqual(t, "suspend", again.Params, []any{"R1:1:1", 1000})
	}
}

// The session's token isn't to be seen in the temporary directory's listing,
// nor blobs read by anyone else.
func TestCacheIsPrivateAndDoesntNameTheSession(t *testing.T) {
	h := newHarness(t)
	temp := os.Getenv("TMPDIR") // the harness's own
	h.session = "abcdef.SECRET"
	h.start()
	dirs, err := filepath.Glob(filepath.Join(temp, "coflux-worker-*"))
	if err != nil || len(dirs) != 1 {
		t.Fatalf("found %v (%v)", dirs, err)
	}
	info, err := os.Stat(dirs[0])
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("mode %v (%v)", info.Mode(), err)
	}
	named, _ := filepath.Glob(filepath.Join(temp, "*SECRET*"))
	if len(named) != 0 {
		t.Errorf("found %v", named)
	}

	h.cancel()
	_ = h.exited()
	if _, err := os.Stat(dirs[0]); !os.IsNotExist(err) {
		t.Errorf("left behind: %v", err)
	}
}
