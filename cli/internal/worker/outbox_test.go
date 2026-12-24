package worker

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/config"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

func appendItem(x *workertest.Executor, sequence int) {
	x.Send("stream_append", map[string]any{
		"execution_id": "R1:1:1", "index": 0, "sequence": sequence, "value": inline(sequence),
	})
}

// said is what the engine was told on a connection about streams and how the
// execution ended, in order.
func said(h *harness, conn int) []string {
	var frames []workertest.Frame
	for _, request := range []string{"stream_append", "stream_close", "put_result", "notify_terminated"} {
		frames = append(frames, h.engine.Frames(request)...)
	}
	slices.SortFunc(frames, func(a, b workertest.Frame) int { return a.Seq - b.Seq })
	var all []string
	for _, f := range frames {
		if f.Conn != conn {
			continue
		}
		if f.Request == "stream_append" {
			all = append(all, fmt.Sprintf("item %v", f.Params[2]))
		} else {
			all = append(all, f.Request)
		}
	}
	return all
}

// Whatever of a stream might have been lost with a connection is sent again
// on the next, in order, and before what would end the execution.
func TestStreamLostWithTheConnectionIsSentAgainInOrder(t *testing.T) {
	h := newHarness(t)
	h.holdReconnects()
	h.start()
	x := h.execute("R1:1:1")
	h.engine.Greet("R1:1:1")

	// The first is confirmed, and the next is sent but isn't.
	appendItem(x, 0)
	h.engine.Expect(t, "sync")
	waitUnsynced(t, h, 0)
	h.engine.OnRequest("sync", nil)
	appendItem(x, 1)
	h.engine.Expect(t, "stream_append")
	h.engine.Expect(t, "stream_append")
	h.engine.Drop()
	h.disconnected()

	// The rest comes while there's no connection.
	appendItem(x, 2)
	x.Send("stream_close", map[string]any{"execution_id": "R1:1:1", "index": 0})
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1", "result": inline("done")})
	x.Exit()
	waitFor(t, func() bool {
		h.worker.mu.RLock()
		defer h.worker.mu.RUnlock()
		return h.worker.executions["R1:1:1"].pendingTerminated
	})
	h.reconnect()
	h.engine.Expect(t, "notify_terminated")
	jsonEqual(t, "sent again", said(h, 2),
		[]any{"item 1", "item 2", "stream_close", "put_result", "notify_terminated"})
}

func waitFor(t *testing.T, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(workertest.Wait); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
	}
}

func unsynced(h *harness) int {
	h.worker.mu.RLock()
	defer h.worker.mu.RUnlock()
	return len(h.worker.executions["R1:1:1"].unsynced)
}

func waitUnsynced(t *testing.T, h *harness, n int) {
	t.Helper()
	waitFor(t, func() bool { return unsynced(h) == n })
}

// A producer waits once there's as much as will be kept, rather than anything
// being dropped, and carries on once the engine has it.
func TestProducerWaitsWhileTooMuchIsKept(t *testing.T) {
	h := newHarness(t)
	h.holdReconnects()
	h.start()
	x := h.execute("R1:1:1")
	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.disconnected()

	const items = maxUnsynced + 50
	go func() {
		for sequence := range items {
			appendItem(x, sequence)
		}
	}()
	waitUnsynced(t, h, maxUnsynced)
	time.Sleep(20 * time.Millisecond)
	if n := unsynced(h); n != maxUnsynced {
		t.Fatalf("%d are kept", n)
	}
	h.reconnect()
	for sequence := range items {
		if f := h.engine.Expect(t, "stream_append"); f.Params[2] != float64(sequence) {
			t.Fatalf("expected item %d, got %s", sequence, f.Raw)
		}
	}
	waitUnsynced(t, h, 0)
}

// An item that can't be stored closes the stream with an error, so that
// consumers know that it isn't all there.
func TestItemThatCantBeStoredFailsTheStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	h := newHarness(t)
	h.cfg.Blobs.Threshold = 1
	h.cfg.Blobs.Stores = []config.BlobStoreConfig{{Type: "http", URL: server.URL}}
	h.start()
	x := h.execute("R1:1:1")
	appendItem(x, 10)
	if f := h.engine.Expect(t, "stream_close"); f.Params[2] == nil {
		t.Fatalf("closed without an error: %s", f.Raw)
	}
}

// Nor does a consumer carry on without an item that can't be fetched.
func TestItemThatCantBeFetchedFailsTheConsumer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	h := newHarness(t)
	h.cfg.Blobs.Stores = []config.BlobStoreConfig{{Type: "http", URL: server.URL}}
	h.start()
	x := h.execute("R1:1:1")
	h.engine.Send("stream_items", "R1:1:1", 0, []any{[]any{0, missingBlob()[0]}})
	h.engine.Send("stream_items", "R1:1:1", 0, []any{[]any{1, []any{"raw", "b", []any{}}}})
	h.engine.Send("stream_closed", "R1:1:1", 0, "complete", nil)
	var closed struct {
		Reason string `json:"reason"`
	}
	x.Expect(t, "stream_closed").Decode(t, &closed)
	if closed.Reason != "errored" {
		t.Fatalf("closed as %q", closed.Reason)
	}
	h.engine.Expect(t, "stream_unsubscribe")
}

// A subscription made while there's no connection is made once there is.
func TestSubscriptionWhileDisconnectedIsMadeLater(t *testing.T) {
	h := newHarness(t)
	h.holdReconnects()
	h.start()
	x := h.execute("R1:1:1")
	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.disconnected()
	x.Send("stream_subscribe", map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 1, "stream_id": "R2:1_0", "from_sequence": 0, "prefetch": 4,
	})
	waitFor(t, func() bool {
		h.worker.streamSubsMu.Lock()
		defer h.worker.streamSubsMu.Unlock()
		return len(h.worker.streamSubs) == 1
	})
	h.reconnect()
	h.engine.Expect(t, "stream_subscribe")
}
