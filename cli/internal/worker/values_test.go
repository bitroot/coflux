package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/config"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

func blobKey(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// readFile is the content of a file the worker handed the adapter.
func readFile(t *testing.T, path any) string {
	t.Helper()
	p, ok := path.(string)
	if !ok || p == "" {
		t.Fatalf("expected a path, got %v", path)
	}
	content, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

// Arguments arrive from the engine as value tuples, and reach the adapter
// as values it can decode: inline data with its references, and blobs
// downloaded to local files, fragments included.
func TestArgumentsAreTranslatedForTheAdapter(t *testing.T) {
	h := newHarness(t)
	h.start()
	fragment := []byte("fragment-bytes")
	large := []byte(`{"type":"dict","items":["k","a long value"]}`)
	h.engine.PutBlob(blobKey(fragment), fragment)
	h.engine.PutBlob(blobKey(large), large)

	x := h.execute("R1:1:1",
		[]any{"raw", "plain", []any{}},
		[]any{"raw", map[string]any{"type": "ref", "index": 3}, []any{
			[]any{"execution", "R0:1:1", "m", "u"},
			[]any{"asset", "A1", "photos", 2, 30},
			[]any{"input", "I1"},
			[]any{"fragment", "bytes", blobKey(fragment), len(fragment), map[string]any{"k": "v"}},
		}},
		[]any{"blob", blobKey(large), len(large), []any{}},
		[]any{"raw", nil, []any{}},
		[]any{"raw", false, []any{}},
	)

	var params struct {
		Arguments []map[string]any `json:"arguments"`
	}
	x.Execute.Decode(t, &params)
	args := params.Arguments
	if len(args) != 5 {
		t.Fatalf("expected five arguments, got %v", args)
	}
	jsonEqual(t, "plain argument", args[0], map[string]any{"type": "inline", "format": "json", "value": "plain"})

	refs := args[1]["references"].([]any)
	jsonEqual(t, "references", refs[:3], []any{
		[]any{"execution", "R0:1:1", "m", "u"},
		[]any{"asset", "A1", "photos", 2, 30},
		[]any{"input", "I1"},
	})
	frag := refs[3].([]any)
	if frag[0] != "fragment" || frag[1] != "bytes" || readFile(t, frag[2]) != string(fragment) || frag[3] != float64(len(fragment)) {
		t.Errorf("fragment reference: %v", frag)
	}
	jsonEqual(t, "fragment metadata", frag[4], map[string]any{"k": "v"})

	if args[2]["type"] != "file" || readFile(t, args[2]["path"]) != string(large) {
		t.Errorf("blob argument: %v", args[2])
	}
	// Null is sent as a value with none, and false as itself.
	jsonEqual(t, "null argument", args[3], map[string]any{"type": "inline", "format": "json"})
	jsonEqual(t, "false argument", args[4], map[string]any{"type": "inline", "format": "json", "value": false})
}

// The checkpoints the engine starts an execution with are handed over
// with the execute message, blob-backed ones as files.
func TestStartingCheckpointsAreHandedOver(t *testing.T) {
	h := newHarness(t)
	h.start()
	large := []byte(strings.Repeat("x", 200))
	h.engine.PutBlob(blobKey(large), large)

	x := h.executeWith("R1:1:1", nil, nil, nil, map[string]any{
		"total": []any{"raw", 3, []any{}},
		"big":   []any{"blob", blobKey(large), len(large), []any{}},
	})
	var params struct {
		Checkpoints map[string]map[string]any `json:"checkpoints"`
	}
	x.Execute.Decode(t, &params)
	jsonEqual(t, "total", params.Checkpoints["total"], map[string]any{"type": "inline", "format": "json", "value": 3})
	if readFile(t, params.Checkpoints["big"]["path"]) != string(large) {
		t.Errorf("big: %v", params.Checkpoints["big"])
	}
}

// The engine always gives a streams config's buffer, null for unbounded,
// and that's what the adapter is given.
func TestStreamsConfigIsHandedOver(t *testing.T) {
	cases := []struct {
		name string
		sent any
		want string
	}{
		{"bounded", map[string]any{"buffer": 2, "timeout_ms": 50}, `"streams":{"buffer":2,"timeout_ms":50}`},
		{"unbounded", map[string]any{"buffer": nil}, `"streams":{"buffer":null}`},
		{"none", nil, ""},
	}
	h := newHarness(t)
	h.start()
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			x := h.executeWith("R1:"+string(rune('1'+i))+":1", nil, nil, c.sent, nil)
			raw := string(x.Execute.Raw)
			if c.want == "" && strings.Contains(raw, `"streams"`) || c.want != "" && !strings.Contains(raw, c.want) {
				t.Errorf("expected %s in %s", c.want, raw)
			}
			x.Exit()
		})
	}
}

// Results go to the engine inline below the blob threshold, and as blobs
// above it, uploaded first.
func TestResultsAreSentInlineOrAsBlobs(t *testing.T) {
	large := strings.Repeat("y", 120)
	largeJSON, _ := json.Marshal(large)
	cases := []struct {
		name   string
		result any
		want   any
	}{
		{"small", inline(map[string]any{"type": "dict", "items": []any{"a", 1}}), []any{"raw", map[string]any{"type": "dict", "items": []any{"a", 1}}, []any{}}},
		{"large", inline(large), []any{"blob", blobKey(largeJSON), len(largeJSON), []any{}}},
		// Null is never worth a blob, whatever the threshold.
		{"null", map[string]any{"type": "inline", "format": "json", "value": nil, "references": []any{}}, []any{"raw", nil, []any{}}},
		{"absent", nil, []any{"raw", nil, []any{}}},
		{"zero", inline(0), []any{"raw", 0, []any{}}},
		{"empty string", inline(""), []any{"raw", "", []any{}}},
		{"false", inline(false), []any{"raw", false, []any{}}},
		{"empty list", inline([]any{}), []any{"raw", []any{}, []any{}}},
	}
	h := newHarness(t)
	h.start()
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			id := "R1:" + string(rune('1'+i)) + ":1"
			x := h.execute(id)
			params := map[string]any{"execution_id": id}
			if c.result != nil {
				params["result"] = c.result
			}
			x.Send("execution_result", params)
			x.Exit()
			result := h.engine.Expect(t, "put_result")
			jsonEqual(t, "put_result", result.Params, []any{id, c.want})
		})
	}
	if content, _ := h.engine.Blob(blobKey(largeJSON)); string(content) != string(largeJSON) {
		t.Errorf("expected the large result to have been uploaded, got %q", content)
	}
}

// A value the adapter wrote to a file is uploaded as a blob, as are the
// fragments it references, which reach the engine by key.
func TestFilesAndFragmentsAreUploaded(t *testing.T) {
	h := newHarness(t)
	h.start()
	dir := t.TempDir()
	data := filepath.Join(dir, "value.json")
	fragment := filepath.Join(dir, "fragment.bin")
	_ = os.WriteFile(data, []byte(`{"type":"ref","index":0}`), 0o644)
	_ = os.WriteFile(fragment, []byte("raw bytes"), 0o644)

	x := h.execute("R1:1:1")
	x.Send("execution_result", map[string]any{
		"execution_id": "R1:1:1",
		"result": map[string]any{
			"type": "file", "format": "json", "path": data,
			"references": []any{[]any{"fragment", "bytes", fragment, 9, map[string]any{}}},
		},
	})
	x.Exit()

	result := h.engine.Expect(t, "put_result")
	jsonEqual(t, "put_result", result.Params, []any{"R1:1:1", []any{
		"blob", blobKey([]byte(`{"type":"ref","index":0}`)), 24,
		[]any{[]any{"fragment", "bytes", blobKey([]byte("raw bytes")), 9, map[string]any{}}},
	}})
	if content, ok := h.engine.Blob(blobKey([]byte("raw bytes"))); !ok || string(content) != "raw bytes" {
		t.Errorf("expected the fragment to have been uploaded, got %q", content)
	}
}

// An error goes to the engine with its traceback broken into frames.
func TestErrorsAreSentWithTheirFrames(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.execute("R1:1:1")
	traceback := "Traceback (most recent call last):\n" +
		"  File \"/app/flows.py\", line 12, in run\n" +
		"    result = step(x)\n" +
		"  File \"/app/steps.py\", line 3, in step\n" +
		"    raise ValueError(\"bad\")\n" +
		"ValueError: bad\n"
	x.Send("execution_error", map[string]any{
		"execution_id": "R1:1:1",
		"error":        map[string]any{"type": "builtins.ValueError", "message": "bad", "traceback": traceback, "retryable": false},
	})
	x.Exit()

	failed := h.engine.Expect(t, "put_error")
	jsonEqual(t, "put_error", failed.Params, []any{"R1:1:1", []any{
		"builtins.ValueError", "bad",
		[]any{
			[]any{"/app/flows.py", 12, "run", "result = step(x)"},
			[]any{"/app/steps.py", 3, "step", "raise ValueError(\"bad\")"},
		},
		false,
	}})
}

func TestTimedOutExecutionIsReported(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.executeWith("R1:1:1", nil, 30, nil, nil)
	x.WaitStopped(t)

	timedOut := h.engine.Expect(t, "put_timeout")
	jsonEqual(t, "put_timeout", timedOut.Params, []any{"R1:1:1", nil})
	h.engine.Expect(t, "notify_terminated")
	if n := len(h.engine.Frames("put_error")); n != 0 {
		t.Errorf("a timeout isn't an error, got %d", n)
	}
}

// Checkpoint writes go to the engine as requests, values composed as
// results are, and a null value is a value, not a reset.
func TestCheckpointWritesAreSentToTheEngine(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.execute("R1:1:1")
	large := strings.Repeat("z", 150)
	largeJSON, _ := json.Marshal(large)

	x.Send("checkpoint_update", map[string]any{
		"execution_id": "R1:1:1",
		"set": map[string]any{
			"empty": map[string]any{"type": "inline", "format": "json", "value": nil, "references": []any{}},
			"big":   inline(large),
		},
		"reset": []string{"cursor"},
	})
	update := h.engine.Expect(t, "checkpoint_update")
	if update.ID == nil {
		t.Fatal("expected the write to be a request, so a flush can wait for it")
	}
	jsonEqual(t, "checkpoint_update", update.Params, []any{"R1:1:1", map[string]any{
		"empty": []any{"raw", nil, []any{}},
		"big":   []any{"blob", blobKey(largeJSON), len(largeJSON), []any{}},
	}, []any{"cursor"}})
}

// A flush is answered only once what was buffered has reached the engine
// and been acknowledged.
func TestFlushWaitsForTheEngineToAcknowledge(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.execute("R1:1:1")
	write := func(n int) {
		x.Send("checkpoint_update", map[string]any{"execution_id": "R1:1:1", "set": map[string]any{"n": inline(n)}})
	}

	// The first write goes at once; the second, within the window, waits.
	write(1)
	h.engine.Expect(t, "checkpoint_update")
	write(2)
	h.engine.OnRequest("checkpoint_update", nil)
	flush := x.Request("flush", map[string]any{"execution_id": "R1:1:1"})

	held := h.engine.Expect(t, "checkpoint_update")
	jsonEqual(t, "flushed write", held.Params, []any{"R1:1:1", map[string]any{"n": []any{"raw", 2, []any{}}}, []any{}})
	if x.Pending() {
		t.Fatal("the flush was answered before the engine acknowledged it")
	}
	h.engine.Reply(held, nil)
	if response := x.Response(t, flush); response.Error != nil || string(response.Result) != "{}" {
		t.Fatalf("flush: %s", response.Raw)
	}
}

// A refusal of a checkpoint write (the execution has completed, say)
// reaches the adapter through the flush that delivered it.
func TestFlushReportsARefusedWrite(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.execute("R1:1:1")
	x.Send("checkpoint_update", map[string]any{"execution_id": "R1:1:1", "set": map[string]any{"n": inline(1)}})
	h.engine.Expect(t, "checkpoint_update")
	h.engine.OnRequest("checkpoint_update", func(workertest.Frame) (any, string) { return nil, "execution_completed" })
	x.Send("checkpoint_update", map[string]any{"execution_id": "R1:1:1", "set": map[string]any{"n": inline(2)}})

	response := x.Call(t, "flush", map[string]any{"execution_id": "R1:1:1"})
	if response.Error == nil || response.Error.Code != "flush_error" || !strings.Contains(response.Error.Message, "execution_completed") {
		t.Fatalf("flush: %s", response.Raw)
	}
}

// Blobs go to the store the worker is configured with, with its token,
// rather than to the engine's.
func TestConfiguredBlobStoreIsUsed(t *testing.T) {
	h := newHarness(t)
	token := "blob-token"
	h.cfg.Blobs.Stores = []config.BlobStoreConfig{
		{Type: "nonsense"},
		{Type: "http", URL: "http://" + h.engine.Host + "/blobs", Token: &token},
	}
	h.start()
	x := h.execute("R1:1:1")
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1", "result": inline(strings.Repeat("q", 120))})
	x.Exit()
	h.engine.Expect(t, "put_result")

	uploads := h.engine.Requests("/blobs/" + blobKey([]byte(`"`+strings.Repeat("q", 120)+`"`)))
	if len(uploads) != 1 || uploads[0].Authorization != "Bearer blob-token" {
		t.Fatalf("uploads: %+v", uploads)
	}
	if !strings.Contains(h.logs.String(), "unknown blob store type: nonsense") {
		t.Errorf("expected the store it couldn't make to be reported:\n%s", h.logs.String())
	}
}
