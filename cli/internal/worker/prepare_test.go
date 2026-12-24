package worker

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/bitroot/coflux/cli/internal/config"
)

func missingBlob() []any {
	return []any{[]any{"blob", strings.Repeat("ab", 32), 5, []any{}}}
}

func TestExecutionWhoseArgumentsCantBeFetchedIsTerminated(t *testing.T) {
	h := newHarness(t)
	h.start()
	h.engine.Send("execute", "R1:1:1", "m", "t", missingBlob(), "R1", "W1", nil, nil, nil)
	h.engine.Expect(t, "put_error")
	h.engine.Expect(t, "notify_terminated")
}

func TestExecutionWhoseCheckpointsCantBeFetchedIsTerminated(t *testing.T) {
	h := newHarness(t)
	h.start()
	checkpoints := map[string]any{"c": missingBlob()[0]}
	h.engine.Send("execute", "R1:1:1", "m", "t", []any{}, "R1", "W1", nil, nil, checkpoints)
	h.engine.Expect(t, "put_error")
	h.engine.Expect(t, "notify_terminated")
}

func TestHungDownloadHoldsNothingElseUp(t *testing.T) {
	h := newHarness(t)
	asked, released := make(chan struct{}, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked <- struct{}{}
		<-released
		_, _ = w.Write([]byte("[1]"))
	}))
	defer server.Close()
	defer release()
	h.cfg.Worker.Concurrency = 2
	h.cfg.Blobs.Stores = []config.BlobStoreConfig{{Type: "http", URL: server.URL}}
	h.start()
	h.execute("R1:1:1")
	h.engine.Send("execute", "R2:1:1", "m", "t", missingBlob(), "R2", "W1", nil, nil, nil)
	<-asked

	// Another execution is stopped while it hangs.
	h.engine.Send("abort", "R1:1:1")
	if f := h.engine.Expect(t, "notify_terminated"); !strings.Contains(f.Raw, "R1:1:1") {
		t.Fatalf("terminated: %s", f.Raw)
	}

	// Aborted before it's ready, it never starts, and isn't an error.
	h.engine.Send("abort", "R2:1:1")
	h.execute("R3:1:1") // after which the abort has been handled
	release()
	if f := h.engine.Expect(t, "notify_terminated"); !strings.Contains(f.Raw, "R2:1:1") {
		t.Fatalf("terminated: %s", f.Raw)
	}
	if errs := h.engine.Frames("put_error"); len(errs) > 0 {
		t.Errorf("reported an error: %s", errs[0].Raw)
	}
}

// Nor does a stream's item, though what follows it in the stream still does so
// in order.
func TestHungStreamItemHoldsNothingElseUp(t *testing.T) {
	h := newHarness(t)
	asked, released := make(chan struct{}, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked <- struct{}{}
		<-released
		_, _ = w.Write([]byte("[1]"))
	}))
	defer server.Close()
	defer release()
	h.cfg.Worker.Concurrency = 2
	h.cfg.Blobs.Stores = []config.BlobStoreConfig{{Type: "http", URL: server.URL}}
	h.start()
	h.execute("R1:1:1")
	consumer := h.execute("R2:1:1")
	h.engine.Send("stream_items", "R2:1:1", 0, []any{[]any{0, missingBlob()[0]}})
	<-asked
	h.engine.Send("stream_items", "R2:1:1", 0, []any{[]any{1, []any{"raw", "b", []any{}}}})
	h.engine.Send("stream_closed", "R2:1:1", 0, "complete", nil)

	h.engine.Send("abort", "R1:1:1")
	if f := h.engine.Expect(t, "notify_terminated"); !strings.Contains(f.Raw, "R1:1:1") {
		t.Fatalf("terminated: %s", f.Raw)
	}

	release()
	for sequence := range 2 {
		var got struct {
			Items [][]any `json:"items"`
		}
		consumer.Expect(t, "stream_items").Decode(t, &got)
		if len(got.Items) != 1 || got.Items[0][0] != float64(sequence) {
			t.Fatalf("expected item %d, got %v", sequence, got.Items)
		}
	}
	consumer.Expect(t, "stream_closed")
}
