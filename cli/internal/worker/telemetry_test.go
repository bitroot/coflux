package worker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type logBody struct {
	Messages []map[string]any `json:"messages"`
}

// A log message goes to the engine's log endpoint, tagged with its run and
// workspace, its values composed for the log API: inline ones as data,
// large ones as blobs, and references by name.
func TestLogMessagesAreSentWithTheirValues(t *testing.T) {
	h, x := started(t)
	large := strings.Repeat("l", 120)
	file := filepath.Join(t.TempDir(), "value.json")
	_ = os.WriteFile(file, []byte(`{"from":"file"}`), 0o644)
	fragment := filepath.Join(t.TempDir(), "fragment.bin")
	_ = os.WriteFile(fragment, []byte("bytes"), 0o644)

	x.Send("log", map[string]any{
		"execution_id": "R1:1:1",
		"level":        4,
		"template":     "{n} {big} {file} {ref}",
		"values": map[string]any{
			"n":    inline(1),
			"big":  inline(large),
			"file": map[string]any{"type": "file", "format": "json", "path": file},
			"ref": map[string]any{"type": "inline", "format": "json", "value": map[string]any{"type": "ref", "index": 0},
				"references": []any{
					[]any{"execution", "R0:1:1", "m", "u"}, []any{"asset", "A1", "n", 1, 2}, []any{"input", "I1"},
					[]any{"fragment", "bytes", fragment, 5, map[string]any{}},
				}},
		},
	})
	x.Send("log", map[string]any{"execution_id": "R1:1:1", "level": 1, "template": "plain"})

	messages := loggedMessages(t, h, 2)
	first, second := messages[0], messages[1]
	message := first
	if ts, _ := message["timestamp"].(float64); ts < float64(time.Now().Add(-time.Minute).UnixMilli()) {
		t.Errorf("timestamp: %v", message["timestamp"])
	}
	delete(message, "timestamp")
	largeJSON := []byte(`"` + large + `"`)
	jsonEqual(t, "log message", message, map[string]any{
		"runId": "R1", "executionId": "R1:1:1", "workspaceId": "W1", "level": 4,
		"template": "{n} {big} {file} {ref}",
		"values": map[string]any{
			"n":    map[string]any{"type": "raw", "data": 1, "references": []any{}},
			"big":  map[string]any{"type": "blob", "key": blobKey(largeJSON), "size": len(largeJSON), "references": []any{}},
			"file": map[string]any{"type": "raw", "data": map[string]any{"from": "file"}, "references": []any{}},
			"ref": map[string]any{"type": "raw", "data": map[string]any{"type": "ref", "index": 0}, "references": []any{
				map[string]any{"type": "execution", "executionId": "R0:1:1", "module": "m", "target": "u"},
				map[string]any{"type": "asset", "assetId": "A1", "name": "n", "totalCount": 1, "totalSize": 2},
				map[string]any{"type": "input", "inputId": "I1"},
				map[string]any{"type": "fragment", "format": "bytes", "blobKey": blobKey([]byte("bytes")), "size": 5, "metadata": map[string]any{}},
			}},
		},
	})
	// Files handed over for a log are the CLI's to clean up.
	for _, path := range []string{file, fragment} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("expected %s to be removed, got %v", path, err)
		}
	}
	if content, _ := h.engine.Blob(blobKey([]byte("bytes"))); string(content) != "bytes" {
		t.Errorf("expected the fragment to have been uploaded, got %q", content)
	}
	plain := second
	if plain["template"] != "plain" || plain["level"] != 1.0 || len(plain["values"].(map[string]any)) != 0 {
		t.Errorf("plain message: %v", plain)
	}
}

// Logs are sent in batches, and a flush sends what's waiting.
func TestLogsAreBatchedAndFlushed(t *testing.T) {
	h := newHarness(t)
	h.cfg.Logs.FlushInterval = time.Hour
	h.cfg.Logs.BatchSize = 3
	h.start()
	x := h.execute("R1:1:1")
	send := func(template string) {
		x.Send("log", map[string]any{"execution_id": "R1:1:1", "level": 2, "template": template})
	}
	send("a")
	send("b")
	send("c")
	if messages := loggedMessages(t, h, 3); len(h.engine.Requests("/logs")) != 1 || len(messages) != 3 {
		t.Fatalf("expected a full batch to be sent as one, got %d batches", len(h.engine.Requests("/logs")))
	}

	send("d")
	x.Call(t, "flush", map[string]any{"execution_id": "R1:1:1"})
	batches := h.engine.Requests("/logs")
	if len(batches) != 2 {
		t.Fatalf("expected the flush to have sent the rest, got %d batches", len(batches))
	}
	var batch logBody
	_ = json.Unmarshal(batches[1].Body, &batch)
	if len(batch.Messages) != 1 || batch.Messages[0]["template"] != "d" {
		t.Errorf("second batch: %v", batch.Messages)
	}
}

// loggedMessages waits until n log messages have been sent, in however
// many batches, and returns them.
func loggedMessages(t *testing.T, h *harness, n int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var messages []map[string]any
		for _, r := range h.engine.Requests("/logs") {
			var body logBody
			_ = json.Unmarshal(r.Body, &body)
			messages = append(messages, body.Messages...)
		}
		if len(messages) >= n {
			return messages
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d log messages, got %d", n, len(messages))
		}
		h.engine.WaitRequests(t, "/logs", len(h.engine.Requests("/logs"))+1)
	}
}

// A metric's definition goes over the connection; its points go to the
// metrics endpoint, tagged with the run.
func TestMetricsAreDefinedAndRecorded(t *testing.T) {
	h, x := started(t)
	x.Send("define_metric", map[string]any{"execution_id": "R1:1:1", "key": "loss", "definition": map[string]any{"units": "nats", "throttle": 0}})
	jsonEqual(t, "define_metric", h.engine.Expect(t, "define_metric").Params, []any{"R1:1:1", "loss", map[string]any{"units": "nats", "throttle": 0}})

	x.Send("metric", map[string]any{"execution_id": "R1:1:1", "key": "loss", "value": 0.5, "at": 3})
	requests := h.engine.WaitRequests(t, "/metrics", 1)
	var body struct {
		Entries []map[string]any `json:"entries"`
	}
	_ = json.Unmarshal(requests[0].Body, &body)
	jsonEqual(t, "metric", body.Entries, []any{map[string]any{
		"runId": "R1", "executionId": "R1:1:1", "workspaceId": "W1", "key": "loss", "value": 0.5, "at": 3,
	}})
	if got := requests[0].Authorization; got != "Bearer S1" {
		t.Errorf("metrics were sent %q", got)
	}
}

// Heartbeats report what's running, and once they've reported nothing,
// stop, so an idle worker doesn't keep the engine busy.
func TestHeartbeatsReportWhatsRunningThenGoQuiet(t *testing.T) {
	h := newHarness(t)
	h.configure = func(w *Worker) { w.heartbeatInterval = 5 * time.Millisecond }
	h.start()
	x := h.execute("R1:1:1")

	var running []any
	for {
		running = h.engine.Expect(t, "record_heartbeats").Params
		if len(running[0].(map[string]any)) > 0 {
			break
		}
	}
	jsonEqual(t, "running", running, []any{map[string]any{"R1:1:1": 1}})

	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1"})
	x.Exit()
	h.engine.Expect(t, "notify_terminated")
	for {
		beat := h.engine.Expect(t, "record_heartbeats").Params
		if len(beat[0].(map[string]any)) == 0 {
			break
		}
	}
	mark := h.engine.Mark()
	time.Sleep(30 * time.Millisecond)
	if beats := h.engine.FramesSince(mark, "record_heartbeats"); len(beats) != 0 {
		t.Errorf("expected an idle worker to stop heartbeating, got %d more", len(beats))
	}

	// On another connection it says so again, once, as the engine may have
	// given it something that was lost with the last.
	mark = h.engine.Mark()
	h.engine.Drop()
	h.engine.WaitConnections(t, 2)
	time.Sleep(50 * time.Millisecond)
	if beats := h.engine.FramesSince(mark, "record_heartbeats"); len(beats) != 1 {
		t.Errorf("expected one heartbeat after reconnecting, got %d", len(beats))
	}
}

// An abort stops the execution's process. The engine already knows how
// it ended, so the worker only reports the process gone.
func TestAbortStopsTheProcess(t *testing.T) {
	h, x := started(t)
	h.engine.Send("abort", "R1:1:1")
	x.WaitStopped(t)
	jsonEqual(t, "notify_terminated", h.engine.Expect(t, "notify_terminated").Params, []any{[]any{"R1:1:1"}})
	for _, request := range []string{"put_result", "put_error", "put_timeout"} {
		if sent := h.engine.Frames(request); len(sent) != 0 {
			t.Errorf("expected no %s for an aborted execution, got %v", request, sent)
		}
	}
}

// The engine is told an execution has started as soon as the worker has
// it.
func TestStartIsReported(t *testing.T) {
	h, _ := started(t)
	jsonEqual(t, "started", h.engine.Expect(t, "started").Params, []any{"R1:1:1", map[string]any{}})
}
