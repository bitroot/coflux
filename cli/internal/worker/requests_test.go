package worker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/workertest"
)

// started runs a worker with one execution under way, and returns the
// harness and the execution's process.
func started(t *testing.T) (*harness, *workertest.Executor) {
	t.Helper()
	h := newHarness(t)
	h.start()
	return h, h.execute("R1:1:1")
}

func TestSubmittedChildCarriesItsWholeDefinition(t *testing.T) {
	h, x := started(t)
	id := x.Request("submit_execution", map[string]any{
		"execution_id": "R1:1:1",
		"module":       "m",
		"target":       "child",
		"type":         "workflow",
		"arguments":    []any{inline(1), inline(strings.Repeat("a", 120))},
		"wait_for":     []any{0},
		"group_id":     2,
		"cache":        map[string]any{"params": []any{0}, "max_age_ms": 60000, "namespace": "ns", "version": "v1"},
		"defer":        map[string]any{"params": true},
		"memo":         []any{1},
		"delay_ms":     500,
		"retries":      map[string]any{"limit": 3, "backoff_min_ms": 100, "backoff_max_ms": 200},
		"recurrent":    true,
		"requires":     map[string]any{"gpu": []any{"A100"}},
		"timeout_ms":   9000,
		"streams":      map[string]any{"buffer": nil, "timeout_ms": 50},
		"concurrency":  map[string]any{"limit": 2, "params": true, "namespace": "pool"},
	})

	submit := h.engine.Expect(t, "submit")
	large := []byte(`"` + strings.Repeat("a", 120) + `"`)
	jsonEqual(t, "submit", submit.Params, []any{
		"m", "child", "workflow",
		[]any{[]any{"raw", 1, []any{}}, []any{"blob", blobKey(large), len(large), []any{}}},
		"R1:1:1", 2, []any{0},
		map[string]any{"params": []any{0}, "max_age_ms": 60000, "namespace": "ns", "version": "v1"},
		map[string]any{"params": true},
		[]any{1}, 500,
		map[string]any{"limit": 3, "backoff_min_ms": 100, "backoff_max_ms": 200},
		true, map[string]any{"gpu": []any{"A100"}}, 9000,
		map[string]any{"buffer": nil, "timeout_ms": 50},
		map[string]any{"limit": 2, "params": true, "namespace": "pool"}, 1,
	})
	h.engine.Reply(submit, []any{"R1:2:1", "m", "child"})
	response := x.Response(t, id)
	jsonEqual(t, "submit result", response.Result, map[string]any{"execution_id": "R1:2:1", "module": "m", "target": "child"})
}

// Left out, the options are sent as the engine's defaults: a task, no
// delay, no timeout.
func TestSubmittedChildWithNoOptions(t *testing.T) {
	h, x := started(t)
	x.Request("submit_execution", map[string]any{"execution_id": "R1:1:1", "module": "m", "target": "t", "arguments": []any{}})
	submit := h.engine.Expect(t, "submit")
	jsonEqual(t, "submit", submit.Params, []any{
		"m", "t", "task", []any{}, "R1:1:1", nil, nil, nil, nil, nil, 0, nil, false, nil, nil, nil, nil, 1,
	})
}

// A refusal reaches the adapter with what the engine said about it.
func TestRefusedSubmissionReachesTheAdapter(t *testing.T) {
	h, x := started(t)
	id := x.Request("submit_execution", map[string]any{"execution_id": "R1:1:1", "module": "m", "target": "t", "arguments": []any{}})
	h.engine.ReplyError(h.engine.Expect(t, "submit"), "limit_exceeded", map[string]any{"limit": "runSteps", "max": 3})
	response := x.Response(t, id)
	if response.Error == nil || response.Error.Code != "submit_error" ||
		response.Error.Message != "engine error: limit_exceeded (limit: runSteps, max: 3)" {
		t.Fatalf("got %s", response.Raw)
	}
}

func TestSelectIsAskedAsTheAdapterAskedIt(t *testing.T) {
	h, x := started(t)
	x.Request("select", map[string]any{
		"execution_id":     "R1:1:1",
		"handles":          []any{map[string]any{"type": "execution", "id": "R1:2:1"}, map[string]any{"type": "stream", "id": "R1:3_0", "sequence": 4}},
		"suspend":          true,
		"timeout_ms":       250,
		"cancel_remaining": true,
	})
	selected := h.engine.Expect(t, "select")
	jsonEqual(t, "select", selected.Params, []any{
		[]any{map[string]any{"type": "execution", "id": "R1:2:1"}, map[string]any{"type": "stream", "id": "R1:3_0", "sequence": 4}},
		"R1:1:1", 250, true, true,
	})
}

// Whatever the outcome of the handle that resolved, the adapter is told
// it in its own terms.
func TestSelectOutcomesReachTheAdapter(t *testing.T) {
	large := []byte(`"` + strings.Repeat("b", 150) + `"`)
	cases := []struct {
		name  string
		reply any
		want  string
	}{
		{"value", map[string]any{"winner": 0, "status": "ok", "value": []any{"raw", 7, []any{[]any{"input", "I1"}}}},
			`{"winner":0,"status":"ok","value":{"type":"inline","format":"json","value":7,"references":[["input","I1"]]}}`},
		{"stream reached", map[string]any{"winner": 1, "status": "ok"}, `{"winner":1,"status":"ok"}`},
		{"error", map[string]any{"winner": 0, "status": "error", "error": map[string]any{"type": "builtins.KeyError", "message": "'k'"}},
			`{"winner":0,"status":"error","error":{"type":"builtins.KeyError","message":"'k'"}}`},
		{"cancelled", map[string]any{"winner": 0, "status": "cancelled"}, `{"winner":0,"status":"cancelled"}`},
		{"dismissed", map[string]any{"winner": 0, "status": "dismissed"}, `{"winner":0,"status":"dismissed"}`},
		{"timeout", map[string]any{"winner": 0, "status": "timeout"}, `{"winner":0,"status":"timeout"}`},
		{"abandoned", map[string]any{"winner": 0, "status": "abandoned"}, `{"winner":0,"status":"abandoned"}`},
		{"crashed", map[string]any{"winner": 0, "status": "crashed"}, `{"winner":0,"status":"crashed"}`},
		{"nothing yet", nil, `null`},
	}
	h, x := started(t)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			id := x.Request("select", map[string]any{"execution_id": "R1:1:1", "handles": []any{}, "suspend": false})
			h.engine.Reply(h.engine.Expect(t, "select"), c.reply)
			response := x.Response(t, id)
			if response.Error != nil {
				t.Fatalf("unexpected error: %s", response.Raw)
			}
			jsonEqual(t, "select result", rawJSON(response.Result), rawJSON([]byte(c.want)))
		})
	}

	// A blob-backed value reaches the adapter as a file.
	h.engine.PutBlob(blobKey(large), large)
	id := x.Request("select", map[string]any{"execution_id": "R1:1:1", "handles": []any{}, "suspend": false})
	h.engine.Reply(h.engine.Expect(t, "select"), map[string]any{"winner": 0, "status": "ok", "value": []any{"blob", blobKey(large), len(large), []any{}}})
	var result struct {
		Value map[string]any `json:"value"`
	}
	x.Response(t, id).Decode(t, &result)
	if result.Value["type"] != "file" || readFile(t, result.Value["path"]) != string(large) {
		t.Errorf("blob value: %v", result.Value)
	}
}

// A status the engine has no use for here is refused rather than guessed
// at.
func TestUnknownSelectStatusIsAnError(t *testing.T) {
	h, x := started(t)
	id := x.Request("select", map[string]any{"execution_id": "R1:1:1", "handles": []any{}, "suspend": false})
	h.engine.Reply(h.engine.Expect(t, "select"), map[string]any{"status": "not_found"})
	response := x.Response(t, id)
	if response.Error == nil || response.Error.Code != "select_error" || !strings.Contains(response.Error.Message, "not_found") {
		t.Fatalf("got %s", response.Raw)
	}
}

// A select is asked again on the next connection if the one it was asked
// on is lost before the answer comes.
func TestSelectIsAskedAgainAfterAReconnect(t *testing.T) {
	h, x := started(t)
	h.engine.Greet("R1:1:1")
	id := x.Request("select", map[string]any{"execution_id": "R1:1:1", "handles": []any{}, "suspend": true})
	h.engine.Expect(t, "select")
	h.engine.Drop()
	again := h.engine.Expect(t, "select")
	if again.Conn != 2 {
		t.Fatalf("expected the select again on the second connection, got connection %d", again.Conn)
	}
	h.engine.Reply(again, map[string]any{"winner": 0, "status": "cancelled"})
	jsonEqual(t, "select result", rawJSON(x.Response(t, id).Result), map[string]any{"winner": 0, "status": "cancelled"})
}

// Anything asked when the connection is lost is asked again on the next, with
// the same key if it has one, and the adapter only sees the answer.
func TestRequestsAreAskedAgainAfterAReconnect(t *testing.T) {
	cases := []struct {
		method, request string
		params          map[string]any
		reply           any
	}{
		{"submit_execution", "submit", map[string]any{"module": "m", "target": "t", "arguments": []any{}}, []any{"R1:2:1", "m", "t"}},
		{"submit_input", "submit_input", map[string]any{"template": "ok?", "key": "k"}, "I1"},
		{"persist_asset", "put_asset", map[string]any{"entries": map[string]any{"a": []any{"b1", 1, map[string]any{}}}}, []any{"A1", nil, 1, 1}},
		{"get_asset", "get_asset", map[string]any{"asset_id": "A1"}, map[string]any{}},
		{"catalog_publish", "catalog_publish", map[string]any{"path": "p", "value": inline(1)}, 1},
		{"catalog_get", "catalog_get", map[string]any{"path": "p"}, nil},
		{"stream_register", "stream_register", map[string]any{"position": 0}, map[string]any{"id": "R1:1_0", "index": 0, "head": -1}},
		{"cancel", "cancel", map[string]any{"handles": []any{}}, nil},
	}
	for _, c := range cases {
		t.Run(c.method, func(t *testing.T) {
			h, x := started(t)
			h.holdReconnects()
			h.engine.Greet("R1:1:1")
			c.params["execution_id"] = "R1:1:1"
			id := x.Request(c.method, c.params)
			first := h.engine.Expect(t, c.request)
			h.engine.Drop()
			h.disconnected()
			h.reconnect()
			again := h.engine.Expect(t, c.request)
			jsonEqual(t, "asked again", again.Params, first.Params)
			h.engine.Reply(again, c.reply)
			if response := x.Response(t, id); response.Error != nil {
				t.Fatalf("got %s", response.Raw)
			}
		})
	}
}

// Nor does it matter if there was no connection when it was first asked. A
// group is sent before any child that's submitted into it.
func TestSubmittingWhileDisconnectedWaits(t *testing.T) {
	h, x := started(t)
	h.holdReconnects()
	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.disconnected()
	x.Send("register_group", map[string]any{"execution_id": "R1:1:1", "group_id": 1, "concurrency": 3})
	child := map[string]any{"execution_id": "R1:1:1", "module": "m", "target": "t", "arguments": []any{}, "group_id": 1}
	x.Request("submit_execution", child)
	x.Request("submit_execution", child)
	h.reconnect()
	group := h.engine.Expect(t, "register_group")
	one, two := h.engine.Expect(t, "submit"), h.engine.Expect(t, "submit")
	if group.Seq > one.Seq {
		t.Error("the group was sent after the child")
	}
	if one.Params[17] == two.Params[17] {
		t.Errorf("both have the key %v", one.Params[17])
	}
}

// What an execution was asking isn't asked again if it's over by the time
// there's a connection: the engine would close it.
func TestEndedExecutionAsksNothingMore(t *testing.T) {
	h, x := started(t)
	h.holdReconnects()
	x.Request("submit_execution", map[string]any{"execution_id": "R1:1:1", "module": "m", "target": "t", "arguments": []any{}})
	h.engine.Expect(t, "submit")
	h.engine.Drop()
	h.disconnected()
	h.reconnect()
	h.engine.Expect(t, "declare_targets")
	h.finished(2)
	time.Sleep(20 * time.Millisecond)
	if n := len(h.engine.Frames("submit")); n != 1 {
		t.Errorf("asked %d times", n)
	}
}

// A worker stops though something's waiting for a connection.
func TestStoppingWhileARequestWaits(t *testing.T) {
	h, x := started(t)
	h.holdReconnects()
	h.engine.Drop()
	h.disconnected()
	x.Send("checkpoint_update", map[string]any{"execution_id": "R1:1:1", "set": map[string]any{"n": inline(1)}})
	x.Request("flush", map[string]any{"execution_id": "R1:1:1"})
	x.Request("submit_execution", map[string]any{"execution_id": "R1:1:1", "module": "m", "target": "t", "arguments": []any{}})
	time.Sleep(20 * time.Millisecond)
	h.cancel()
	_ = h.exited()
}

// A checkpoint that the result follows reaches the engine first, though both
// were given while there was no connection. Running out of time in the
// meantime doesn't lose the result.
func TestCheckpointAndResultGivenWhileDisconnected(t *testing.T) {
	h := newHarness(t)
	h.start()
	x := h.executeWith("R1:1:1", nil, 300, nil, nil)
	h.holdReconnects()
	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	h.disconnected()
	x.Send("checkpoint_update", map[string]any{"execution_id": "R1:1:1", "set": map[string]any{"n": inline(1)}})
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1", "result": inline("done")})
	x.Exit()
	time.Sleep(400 * time.Millisecond)
	h.reconnect()
	checkpoint, result := h.engine.Expect(t, "checkpoint_update"), h.engine.Expect(t, "put_result")
	if checkpoint.Seq > result.Seq {
		t.Error("the result was sent before the checkpoint")
	}
	h.engine.Expect(t, "notify_terminated")
	if frames := h.engine.Frames("put_timeout"); len(frames) > 0 {
		t.Error("it was said to have run out of time")
	}
}

func TestSuspensionsAreSentWithWhatTheyWaitFor(t *testing.T) {
	cases := []struct {
		name   string
		params map[string]any
		want   []any
	}{
		{"as soon as possible", map[string]any{}, []any{"R1:1:1", nil}},
		{"until a time", map[string]any{"execute_after": 1700000000000}, []any{"R1:1:1", 1700000000000}},
		{"for a stream", map[string]any{"stream_wait": map[string]any{"stream_id": "R2:1_0", "sequence": 5}},
			[]any{"R1:1:1", nil, map[string]any{"stream_id": "R2:1_0", "sequence": 5}}},
		{"for a catalog path", map[string]any{"catalog_wait": map[string]any{"path": "models/best"}},
			[]any{"R1:1:1", nil, map[string]any{"path": "models/best"}}},
	}
	h := newHarness(t)
	h.start()
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			id := "R1:" + string(rune('1'+i)) + ":1"
			x := h.execute(id)
			c.params["execution_id"] = id
			response := x.Call(t, "suspend", c.params)
			if response.Error != nil || string(response.Result) != "{}" {
				t.Fatalf("suspend: %s", response.Raw)
			}
			suspended := h.engine.Expect(t, "suspend")
			c.want[0] = id
			jsonEqual(t, "suspend", suspended.Params, c.want)
			x.Exit()
		})
	}
}

func TestAssetIsPersistedFromFilesAndExistingEntries(t *testing.T) {
	h, x := started(t)
	dir := t.TempDir()
	first := filepath.Join(dir, "data.json")
	second := filepath.Join(dir, "sub", "data.json")
	plain := filepath.Join(dir, "README")
	_ = os.MkdirAll(filepath.Dir(second), 0o755)
	_ = os.WriteFile(first, []byte("[1]"), 0o644)
	_ = os.WriteFile(second, []byte("[2, 3]"), 0o644)
	_ = os.WriteFile(plain, []byte("hello"), 0o644)

	id := x.Request("persist_asset", map[string]any{
		"execution_id": "R1:1:1",
		"paths":        map[string]any{"data.json": first, "sub/data.json": second, "README": plain},
		"metadata":     map[string]any{"name": "results"},
		"entries":      map[string]any{"old.bin": []any{"oldkey", 10, map[string]any{}}},
	})
	put := h.engine.Expect(t, "put_asset")
	// Entries are keyed by their path within the asset, so files with the
	// same name in different directories are kept apart.
	jsonEqual(t, "put_asset", put.Params, []any{"R1:1:1", "results", map[string]any{
		"data.json":     []any{blobKey([]byte("[1]")), 3, map[string]any{"type": "application/json"}},
		"sub/data.json": []any{blobKey([]byte("[2, 3]")), 6, map[string]any{"type": "application/json"}},
		"README":        []any{blobKey([]byte("hello")), 5, map[string]any{}},
		"old.bin":       []any{"oldkey", 10, map[string]any{}},
	}})
	if content, _ := h.engine.Blob(blobKey([]byte("[2, 3]"))); string(content) != "[2, 3]" {
		t.Errorf("expected the files to have been uploaded, got %q", content)
	}

	h.engine.Reply(put, []any{"A1", "results", 4, 24})
	jsonEqual(t, "persist result", rawJSON(x.Response(t, id).Result), map[string]any{
		"asset_id": "A1", "reference": []any{"asset", "A1", "results", 4, 24},
	})
}

func TestAssetEntriesAreFetched(t *testing.T) {
	h, x := started(t)
	id := x.Request("get_asset", map[string]any{"execution_id": "R1:1:1", "asset_id": "A1"})
	got := h.engine.Expect(t, "get_asset")
	jsonEqual(t, "get_asset", got.Params, []any{"A1", "R1:1:1"})
	h.engine.Reply(got, map[string]any{"a.txt": []any{"key", 3, map[string]any{"type": "text/plain"}}})
	jsonEqual(t, "entries", rawJSON(x.Response(t, id).Result), map[string]any{
		"entries": map[string]any{"a.txt": []any{"key", 3, map[string]any{"type": "text/plain"}}},
	})

	id = x.Request("get_asset", map[string]any{"execution_id": "R1:1:1", "asset_id": "A9"})
	h.engine.ReplyError(h.engine.Expect(t, "get_asset"), "not_found")
	if response := x.Response(t, id); response.Error == nil || response.Error.Code != "get_asset_error" {
		t.Fatalf("got %s", response.Raw)
	}
}

func TestCatalogPublishAndGet(t *testing.T) {
	h, x := started(t)
	id := x.Request("catalog_publish", map[string]any{"execution_id": "R1:1:1", "path": "models/best", "value": inline("v1")})
	published := h.engine.Expect(t, "catalog_publish")
	jsonEqual(t, "catalog_publish", published.Params, []any{"R1:1:1", "models/best", []any{"raw", "v1", []any{}}, 1})
	h.engine.Reply(published, 3)
	jsonEqual(t, "publish result", rawJSON(x.Response(t, id).Result), map[string]any{"number": 3})

	id = x.Request("catalog_get", map[string]any{"execution_id": "R1:1:1", "path": "models/best"})
	got := h.engine.Expect(t, "catalog_get")
	jsonEqual(t, "catalog_get", got.Params, []any{"R1:1:1", "models/best", nil})
	h.engine.Reply(got, nil)
	jsonEqual(t, "nothing there", rawJSON(x.Response(t, id).Result), map[string]any{"version": nil})

	large := []byte(`"` + strings.Repeat("c", 150) + `"`)
	h.engine.PutBlob(blobKey(large), large)
	id = x.Request("catalog_get", map[string]any{"execution_id": "R1:1:1", "path": "models/best", "number": 2})
	got = h.engine.Expect(t, "catalog_get")
	jsonEqual(t, "catalog_get by number", got.Params, []any{"R1:1:1", "models/best", 2})
	h.engine.Reply(got, map[string]any{"number": 2, "value": []any{"blob", blobKey(large), len(large), []any{}}})
	var result struct {
		Version struct {
			Number int            `json:"number"`
			Value  map[string]any `json:"value"`
		} `json:"version"`
	}
	x.Response(t, id).Decode(t, &result)
	if result.Version.Number != 2 || readFile(t, result.Version.Value["path"]) != string(large) {
		t.Errorf("version: %+v", result.Version)
	}
}

// The engine refuses a catalog request with a bare code, which the adapter
// is given as the error's code, to act on.
func TestCatalogRefusalsKeepTheEnginesCode(t *testing.T) {
	h, x := started(t)
	for _, code := range []string{"invalid_path", "asset_not_found", "invisible", "not_implemented"} {
		t.Run(code, func(t *testing.T) {
			id := x.Request("catalog_publish", map[string]any{"execution_id": "R1:1:1", "path": "p", "value": inline(1)})
			h.engine.ReplyError(h.engine.Expect(t, "catalog_publish"), code)
			response := x.Response(t, id)
			want := code
			if code == "not_implemented" {
				want = "catalog_error"
			}
			if response.Error == nil || response.Error.Code != want || response.Error.Message != "engine error: "+code {
				t.Fatalf("got %s", response.Raw)
			}

			id = x.Request("catalog_get", map[string]any{"execution_id": "R1:1:1", "path": "p"})
			h.engine.ReplyError(h.engine.Expect(t, "catalog_get"), code)
			response = x.Response(t, id)
			if response.Error == nil || response.Error.Code != want || response.Error.Message != "engine error: "+code {
				t.Fatalf("get: got %s", response.Raw)
			}
		})
	}
}

func TestGroupIsRegistered(t *testing.T) {
	h, x := started(t)
	x.Send("register_group", map[string]any{"execution_id": "R1:1:1", "group_id": 1, "name": "batch", "concurrency": 3})
	x.Send("register_group", map[string]any{"execution_id": "R1:1:1", "group_id": 2, "name": nil})
	jsonEqual(t, "named", h.engine.Expect(t, "register_group").Params, []any{"R1:1:1", 1, "batch", 3})
	jsonEqual(t, "unnamed", h.engine.Expect(t, "register_group").Params, []any{"R1:1:1", 2, nil, 0})
}

func TestCancelIsSentForTheHandles(t *testing.T) {
	h, x := started(t)
	handles := []any{map[string]any{"type": "execution", "id": "R1:2:1"}, map[string]any{"type": "input", "id": "I1"}}
	id := x.Request("cancel", map[string]any{"execution_id": "R1:1:1", "handles": handles})
	cancelled := h.engine.Expect(t, "cancel")
	jsonEqual(t, "cancel", cancelled.Params, []any{handles, "R1:1:1"})
	h.engine.Reply(cancelled, nil)
	if response := x.Response(t, id); response.Error != nil || string(response.Result) != "{}" {
		t.Fatalf("got %s", response.Raw)
	}

	id = x.Request("cancel", map[string]any{"execution_id": "R1:1:1", "handles": []any{}})
	h.engine.ReplyError(h.engine.Expect(t, "cancel"), "invalid_handle")
	if response := x.Response(t, id); response.Error == nil || response.Error.Code != "cancel_error" {
		t.Fatalf("got %s", response.Raw)
	}
}

func TestInputIsSubmitted(t *testing.T) {
	h, x := started(t)
	id := x.Request("submit_input", map[string]any{
		"execution_id": "R1:1:1",
		"template":     "Approve {amount}?",
		"placeholders": map[string]any{"amount": inline(10)},
		"schema":       `{"type":"boolean"}`,
		"key":          "approve",
		"title":        "Approval",
		"actions":      []any{"Yes", "No"},
		"initial":      true,
		"requires":     map[string]any{"role": []any{"admin"}},
	})
	submitted := h.engine.Expect(t, "submit_input")
	jsonEqual(t, "submit_input", submitted.Params, []any{
		"R1:1:1", "Approve {amount}?", map[string]any{"amount": []any{"raw", 10, []any{}}},
		`{"type":"boolean"}`, "approve", "Approval", []any{"Yes", "No"}, true, map[string]any{"role": []any{"admin"}},
	})
	h.engine.Reply(submitted, "I1")
	jsonEqual(t, "input result", rawJSON(x.Response(t, id).Result), map[string]any{"input_id": "I1"})
}

func TestBlobsAreDownloadedWholeOrInPartAndUploaded(t *testing.T) {
	h, x := started(t)
	content := []byte("0123456789")
	h.engine.PutBlob(blobKey(content), content)
	dir := t.TempDir()

	whole := filepath.Join(dir, "nested", "whole")
	if r := x.Call(t, "download_blob", map[string]any{"execution_id": "R1:1:1", "blob_key": blobKey(content), "target_path": whole}); r.Error != nil {
		t.Fatalf("download: %s", r.Raw)
	}
	if readFile(t, whole) != "0123456789" {
		t.Errorf("whole: %q", readFile(t, whole))
	}

	part := filepath.Join(dir, "part")
	x.Call(t, "download_blob", map[string]any{"execution_id": "R1:1:1", "blob_key": blobKey(content), "target_path": part, "offset": 2, "length": 3})
	if readFile(t, part) != "234" {
		t.Errorf("part: %q", readFile(t, part))
	}
	rest := filepath.Join(dir, "rest")
	x.Call(t, "download_blob", map[string]any{"execution_id": "R1:1:1", "blob_key": blobKey(content), "target_path": rest, "offset": 7})
	if readFile(t, rest) != "789" {
		t.Errorf("rest: %q", readFile(t, rest))
	}

	missing := x.Call(t, "download_blob", map[string]any{"execution_id": "R1:1:1", "blob_key": blobKey([]byte("nope")), "target_path": filepath.Join(dir, "missing")})
	if missing.Error == nil || missing.Error.Code != "download_error" {
		t.Errorf("missing: %s", missing.Raw)
	}

	source := filepath.Join(dir, "upload")
	_ = os.WriteFile(source, []byte("uploaded"), 0o644)
	uploaded := x.Call(t, "upload_blob", map[string]any{"execution_id": "R1:1:1", "source_path": source})
	jsonEqual(t, "upload result", rawJSON(uploaded.Result), map[string]any{"blob_key": blobKey([]byte("uploaded"))})
	if stored, _ := h.engine.Blob(blobKey([]byte("uploaded"))); string(stored) != "uploaded" {
		t.Errorf("stored: %q", stored)
	}
}

func TestRefusedInputReachesTheAdapter(t *testing.T) {
	h, x := started(t)
	id := x.Request("submit_input", map[string]any{"execution_id": "R1:1:1", "template": "Init?", "initial": map[string]any{"value": 1}})
	h.engine.ReplyError(h.engine.Expect(t, "submit_input"), "invalid_initial")
	response := x.Response(t, id)
	if response.Error == nil || response.Error.Code != "input_error" || response.Error.Message != "engine error: invalid_initial" {
		t.Fatalf("got %s", response.Raw)
	}
}

// Only inline and file values are understood; anything else is sent as
// null, dropping its references.
func TestValueOfAnUnknownTypeIsSentAsNull(t *testing.T) {
	h, x := started(t)
	x.Request("submit_execution", map[string]any{
		"execution_id": "R1:1:1",
		"module":       "m",
		"target":       "t",
		"arguments": []any{map[string]any{
			"type":       "raw",
			"data":       map[string]any{"type": "ref", "index": 0},
			"references": []any{[]any{"input", "I1"}},
		}},
	})
	submit := h.engine.Expect(t, "submit")
	jsonEqual(t, "arguments", submit.Params[3], []any{[]any{"raw", nil, []any{}}})
}
