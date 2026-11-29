package pool

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
	"github.com/bitroot/coflux/cli/internal/version"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

func TestStartWarmsUpToFourProcesses(t *testing.T) {
	f := startPool(t, 8)
	if n := len(f.adapter.Spawned()); n != 4 {
		t.Fatalf("expected four warm processes, got %d", n)
	}
}

func TestExecuteSendsTheExecutionToAProcess(t *testing.T) {
	f := startPool(t, 1)
	buffer, timeout := 4, 250
	args := []adapter.Argument{{Type: "inline", Format: "json", Value: "a"}}
	checkpoints := map[string]*adapter.Value{"n": {Type: "inline", Format: "json", Value: 3.0}}
	streams := &adapter.StreamsConfig{Buffer: &buffer, TimeoutMs: &timeout}
	if err := f.pool.Execute(context.Background(), "R1:1:1", "m", "t", args, 0, streams, checkpoints); err != nil {
		t.Fatal(err)
	}
	x := f.adapter.NextExecute(t)

	var params map[string]any
	x.Execute.Decode(t, &params)
	dir, _ := params["working_dir"].(string)
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Fatalf("expected a working directory for the execution, got %q", dir)
	}
	delete(params, "working_dir")
	want := map[string]any{
		"execution_id": "R1:1:1",
		"module":       "m",
		"target":       "t",
		"arguments":    []any{map[string]any{"type": "inline", "format": "json", "value": "a"}},
		"streams":      map[string]any{"buffer": 4.0, "timeout_ms": 250.0},
		"checkpoints":  map[string]any{"n": map[string]any{"type": "inline", "format": "json", "value": 3.0}},
	}
	if !reflect.DeepEqual(params, want) {
		t.Fatalf("execute params:\n got  %v\n want %v", params, want)
	}

	// And the directory goes once the execution has.
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1"})
	x.Exit()
	f.handler.next(t, "NotifyTerminated")
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("expected the working directory to be removed, got %v", err)
	}
}

// Without a streams config the key is left out, so the adapter falls back
// to the target's own; with one, an unbounded buffer is sent as null.
func TestStreamsConfigIsOmittedOrSentWithItsBuffer(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)
	if strings.Contains(string(x.Execute.Raw), `"streams"`) {
		t.Errorf("expected no streams key without a config: %s", x.Execute.Raw)
	}

	if err := f.pool.Execute(context.Background(), "R1:2:1", "m", "t", nil, 0, &adapter.StreamsConfig{}, nil); err != nil {
		t.Fatal(err)
	}
	y := f.adapter.NextExecute(t)
	if !strings.Contains(string(y.Execute.Raw), `"streams":{"buffer":null}`) {
		t.Errorf("expected an unbounded buffer as null: %s", y.Execute.Raw)
	}
}

func TestResultIsReportedAfterCheckpointsAreFlushed(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Send("checkpoint_update", map[string]any{
		"execution_id": "R1:1:1",
		"set":          map[string]any{"total": map[string]any{"type": "inline", "format": "json", "value": 3}},
		"reset":        []string{"cursor"},
	})
	x.Send("execution_result", map[string]any{
		"execution_id": "R1:1:1",
		"result":       map[string]any{"type": "inline", "format": "json", "value": "ok"},
	})
	x.Exit()

	set := f.handler.next(t, "SetCheckpoints")
	if set[0] != "R1:1:1" || set[1].(map[string]*adapter.Value)["total"].Value != 3.0 || !reflect.DeepEqual(set[2], []string{"cursor"}) {
		t.Errorf("checkpoint update: %v", set)
	}
	result := f.handler.next(t, "ReportResult")
	if v := result[1].(*adapter.Value); v.Value != "ok" {
		t.Errorf("result: %+v", v)
	}
	f.handler.next(t, "NotifyTerminated")
	f.mustSequence(t, "SetCheckpoints", "FlushCheckpoints", "ReportResult", "NotifyTerminated")
	if f.handler.count("ReportError") != 0 {
		t.Error("a process that exits after its result hasn't failed")
	}
}

// A streaming task keeps sending after its result, so the pool keeps
// reading until the process exits.
func TestMessagesAfterTheResultAreStillHandled(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1"})
	x.Send("stream_append", map[string]any{
		"execution_id": "R1:1:1", "index": 0, "sequence": 7,
		"value": map[string]any{"type": "inline", "format": "json", "value": "item"},
	})
	x.Send("stream_close", map[string]any{"execution_id": "R1:1:1", "index": 0})
	x.Exit()

	appended := f.handler.next(t, "StreamAppend")
	if appended[1] != 0 || appended[2] != 7 || appended[3].(*adapter.Value).Value != "item" {
		t.Errorf("append: %v", appended)
	}
	closed := f.handler.next(t, "StreamClose")
	if closed[2].(*adapter.StreamCloseError) != nil || closed[3].(*string) != nil {
		t.Errorf("a clean close carries no error or reason: %v", closed)
	}
	f.handler.next(t, "NotifyTerminated")
	f.mustSequence(t, "ReportResult", "StreamAppend", "StreamClose", "NotifyTerminated")
}

// An error is the end: nothing the process sends after it is read.
func TestErrorIsReportedAndEndsTheExecution(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Send("execution_error", map[string]any{
		"execution_id": "R1:1:1",
		"error":        map[string]any{"type": "builtins.ValueError", "message": "bad", "traceback": "tb", "retryable": false},
	})
	x.Send("log", map[string]any{"execution_id": "R1:1:1", "level": 2, "template": "late"})
	f.handler.next(t, "NotifyTerminated")

	reported := f.handler.next(t, "ReportError")
	if reported[1] != "builtins.ValueError" || reported[2] != "bad" || reported[3] != "tb" || *reported[4].(*bool) != false {
		t.Errorf("error: %v", reported)
	}
	f.mustSequence(t, "FlushCheckpoints", "ReportError", "NotifyTerminated")
	if f.handler.count("RecordLog") != 0 {
		t.Error("expected nothing after the error to be read")
	}
}

// A process that dies without reporting anything has crashed. What it
// wrote to its checkpoints is landed before the error, since the error is
// what schedules the retry that resumes from them.
func TestProcessThatExitsWithoutReportingIsAnError(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Send("checkpoint_update", map[string]any{
		"execution_id": "R1:1:1",
		"set":          map[string]any{"n": map[string]any{"type": "inline", "format": "json", "value": 1}},
	})
	x.Exit()

	reported := f.handler.next(t, "ReportError")
	if reported[1] != "internal" {
		t.Errorf("expected an internal error, got %v", reported)
	}
	f.handler.next(t, "NotifyTerminated")
	f.mustSequence(t, "SetCheckpoints", "FlushCheckpoints", "ReportError", "NotifyTerminated")
}

func TestUnknownMethodIsAnInternalError(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Send("no_such_method", map[string]any{"execution_id": "R1:1:1"})
	reported := f.handler.next(t, "ReportError")
	if reported[1] != "internal" || !strings.Contains(reported[2].(string), "no_such_method") {
		t.Errorf("error: %v", reported)
	}
	f.handler.next(t, "NotifyTerminated")
}

// A line that isn't JSON is skipped, rather than ending the execution.
func TestLineThatIsntJSONIsSkipped(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.SendLine("leaked from print()")
	x.SendLine(`{"method":"execution_result","params":{"execution_id":"R1:1:1","result":{"type":"inline","format":"json","value":NaN}}}`)
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1"})
	x.Exit()

	f.handler.next(t, "ReportResult")
	f.handler.next(t, "NotifyTerminated")
	if n := f.handler.count("ReportResult"); n != 1 {
		t.Errorf("expected one result, got %d", n)
	}
}

// The timeout is the CLI's to enforce: the process is killed, whatever it
// wrote to its checkpoints is landed, and only then is the timeout
// reported.
func TestExecutionPastItsTimeoutIsKilledAndReportedAsTimedOut(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 30)
	var params struct {
		WorkingDir string `json:"working_dir"`
	}
	x.Execute.Decode(t, &params)
	x.Send("checkpoint_update", map[string]any{
		"execution_id": "R1:1:1",
		"set":          map[string]any{"n": map[string]any{"type": "inline", "format": "json", "value": 1}},
	})

	x.WaitStopped(t)
	f.handler.next(t, "ReportTimeout")
	f.handler.next(t, "NotifyTerminated")
	f.mustSequence(t, "SetCheckpoints", "FlushCheckpoints", "ReportTimeout", "NotifyTerminated")
	if n := f.handler.count("ReportError"); n != 0 {
		t.Errorf("a timeout isn't an error, got %d errors", n)
	}
	if _, err := os.Stat(params.WorkingDir); !os.IsNotExist(err) {
		t.Errorf("expected the working directory to be removed, got %v", err)
	}
}

// A request waiting on the engine doesn't hold up the rest: a select
// waiting for a child must not stop the appends the child is waiting on,
// or other requests being answered.
func TestRequestsAreAnsweredWhileAnotherIsWaiting(t *testing.T) {
	f := startPool(t, 1)
	release := make(chan struct{})
	f.handler.answer("Select", func([]any) (any, error) {
		<-release
		return nil, nil
	})
	f.handler.answer("GetAsset", func([]any) (any, error) { return map[string]any{}, nil })
	x := f.execute(t, "R1:1:1", 0)

	selectID := x.Request("select", map[string]any{"execution_id": "R1:1:1", "handles": []any{}, "suspend": true})
	f.handler.next(t, "Select")
	x.Send("stream_append", map[string]any{
		"execution_id": "R1:1:1", "index": 0, "sequence": 0,
		"value": map[string]any{"type": "inline", "format": "json", "value": 1},
	})
	f.handler.next(t, "StreamAppend")
	x.Call(t, "get_asset", map[string]any{"execution_id": "R1:1:1", "asset_id": "A1"})

	close(release)
	if response := x.Response(t, selectID); string(response.Result) != "null" {
		t.Errorf("expected an expired wait to answer null, got %s", response.Result)
	}
}

// Every request the engine's side refuses reaches the adapter as an error
// with a code that says which request it was.
func TestRefusedRequestsReachTheAdapterWithTheirCode(t *testing.T) {
	cases := []struct {
		method  string
		handler string
		params  map[string]any
		code    string
	}{
		{"submit_execution", "SubmitExecution", map[string]any{"module": "m", "target": "t", "arguments": []any{}}, "submit_error"},
		{"select", "Select", map[string]any{"handles": []any{}}, "select_error"},
		{"stream_register", "StreamRegister", map[string]any{"position": 0}, "stream_register_error"},
		{"persist_asset", "PersistAsset", map[string]any{}, "persist_error"},
		{"get_asset", "GetAsset", map[string]any{"asset_id": "A1"}, "get_asset_error"},
		{"catalog_publish", "CatalogPublish", map[string]any{"path": "p"}, "catalog_error"},
		{"catalog_get", "CatalogGet", map[string]any{"path": "p"}, "catalog_error"},
		{"download_blob", "DownloadBlob", map[string]any{"blob_key": "k", "target_path": "/x"}, "download_error"},
		{"upload_blob", "UploadBlob", map[string]any{"source_path": "/x"}, "upload_error"},
		{"flush", "FlushBuffers", map[string]any{}, "flush_error"},
		{"suspend", "Suspend", map[string]any{}, "suspend_error"},
		{"cancel", "Cancel", map[string]any{"handles": []any{}}, "cancel_error"},
		{"submit_input", "SubmitInput", map[string]any{"template": "?"}, "input_error"},
	}
	f := startPool(t, 1)
	for _, c := range cases {
		f.handler.answer(c.handler, errorf("refused: %s", c.method))
	}
	x := f.execute(t, "R1:1:1", 0)
	for _, c := range cases {
		t.Run(c.method, func(t *testing.T) {
			c.params["execution_id"] = "R1:1:1"
			response := x.Call(t, c.method, c.params)
			if response.Error == nil || response.Error.Code != c.code || response.Error.Message != "refused: "+c.method {
				t.Fatalf("expected %s, got %s", c.code, response.Raw)
			}
			if string(response.Result) != "null" {
				t.Errorf("expected a null result alongside the error, got %s", response.Result)
			}
		})
	}

	// Params that don't fit the request are refused before the engine is
	// asked anything.
	response := x.Call(t, "select", map[string]any{"execution_id": "R1:1:1", "handles": "nope"})
	if response.Error == nil || response.Error.Code != "parse_error" {
		t.Fatalf("expected a parse error, got %s", response.Raw)
	}
}

// A catalog refusal with a code of the engine's own keeps it, so the
// adapter can tell an invisible version from a bad path.
func TestCatalogRefusalKeepsTheEnginesCode(t *testing.T) {
	f := startPool(t, 1)
	f.handler.answer("CatalogGet", func([]any) (any, error) {
		return nil, &adapter.RequestError{Code: "invisible", Message: "engine error: invisible"}
	})
	x := f.execute(t, "R1:1:1", 0)

	response := x.Call(t, "catalog_get", map[string]any{"execution_id": "R1:1:1", "path": "p"})
	if response.Error == nil || response.Error.Code != "invisible" || response.Error.Message != "engine error: invisible" {
		t.Fatalf("got %s", response.Raw)
	}
}

func TestRequestResultsReachTheAdapter(t *testing.T) {
	f := startPool(t, 1)
	winner := 1
	f.handler.answer("SubmitExecution", func([]any) (any, error) {
		return map[string]any{"execution_id": "R1:2:1", "module": "m", "target": "u"}, nil
	})
	f.handler.answer("Select", func([]any) (any, error) {
		return &adapter.SelectResult{Winner: &winner, Status: "ok", Value: &adapter.Value{Type: "inline", Format: "json", Value: 5.0}}, nil
	})
	f.handler.answer("StreamRegister", func([]any) (any, error) {
		return &adapter.StreamRegisterResult{ID: "R1:1_2", Index: 2, Head: 4}, nil
	})
	f.handler.answer("PersistAsset", func([]any) (any, error) {
		return map[string]any{"asset_id": "A1", "reference": []any{"asset", "A1", nil, 1, 3}}, nil
	})
	f.handler.answer("GetAsset", func([]any) (any, error) {
		return map[string]any{"a.txt": []any{"key", 3, map[string]any{}}}, nil
	})
	f.handler.answer("CatalogPublish", func([]any) (any, error) { return int64(3), nil })
	f.handler.answer("CatalogGet", func([]any) (any, error) {
		return &adapter.CatalogGetResult{Number: 2, Value: &adapter.Value{Type: "inline", Format: "json", Value: "v"}}, nil
	})
	f.handler.answer("UploadBlob", func([]any) (any, error) { return "key", nil })
	f.handler.answer("SubmitInput", func([]any) (any, error) { return "I1", nil })
	x := f.execute(t, "R1:1:1", 0)

	cases := []struct {
		method string
		params map[string]any
		want   string
	}{
		{"submit_execution", map[string]any{"module": "m", "target": "u", "arguments": []any{}}, `{"execution_id":"R1:2:1","module":"m","target":"u"}`},
		{"select", map[string]any{"handles": []any{}}, `{"status":"ok","value":{"type":"inline","format":"json","value":5},"winner":1}`},
		{"stream_register", map[string]any{"position": 0}, `{"head":4,"id":"R1:1_2","index":2}`},
		{"persist_asset", map[string]any{}, `{"asset_id":"A1","reference":["asset","A1",null,1,3]}`},
		{"get_asset", map[string]any{"asset_id": "A1"}, `{"entries":{"a.txt":["key",3,{}]}}`},
		{"catalog_publish", map[string]any{"path": "p"}, `{"number":3}`},
		{"catalog_get", map[string]any{"path": "p"}, `{"version":{"number":2,"value":{"type":"inline","format":"json","value":"v"}}}`},
		{"download_blob", map[string]any{"blob_key": "k", "target_path": "/x"}, `{}`},
		{"upload_blob", map[string]any{"source_path": "/x"}, `{"blob_key":"key"}`},
		{"flush", map[string]any{}, `{}`},
		{"suspend", map[string]any{}, `{}`},
		{"cancel", map[string]any{"handles": []any{}}, `{}`},
		{"submit_input", map[string]any{"template": "?"}, `{"input_id":"I1"}`},
	}
	for _, c := range cases {
		t.Run(c.method, func(t *testing.T) {
			c.params["execution_id"] = "R1:1:1"
			response := x.Call(t, c.method, c.params)
			if response.Error != nil {
				t.Fatalf("unexpected error: %s", response.Raw)
			}
			assertJSON(t, response.Result, c.want)
		})
	}

	// Nothing at a catalog path yet is an answer, not an error.
	f.handler.answer("CatalogGet", func([]any) (any, error) { return (*adapter.CatalogGetResult)(nil), nil })
	response := x.Call(t, "catalog_get", map[string]any{"execution_id": "R1:1:1", "path": "p"})
	assertJSON(t, response.Result, `{"version":null}`)
}

// What the adapter asks for is passed on as it was asked.
func TestRequestParamsArePassedOn(t *testing.T) {
	f := startPool(t, 1)
	f.handler.answer("StreamRegister", func([]any) (any, error) {
		return &adapter.StreamRegisterResult{ID: "R1:1_0", Index: 0, Head: -1}, nil
	})
	x := f.execute(t, "R1:1:1", 0)

	x.Call(t, "download_blob", map[string]any{"execution_id": "R1:1:1", "blob_key": "k", "target_path": "/x", "offset": 4, "length": 8})
	download := f.handler.next(t, "DownloadBlob")
	if download[1] != "k" || download[2] != "/x" || *download[3].(*int64) != 4 || *download[4].(*int64) != 8 {
		t.Errorf("download: %v", download)
	}

	x.Call(t, "stream_register", map[string]any{"execution_id": "R1:1:1", "position": 1, "buffer": 2})
	register := f.handler.next(t, "StreamRegister")
	if register[1] != 1 || *register[2].(*int) != 2 || register[3].(*int) != nil {
		t.Errorf("register: %v", register)
	}

	x.Call(t, "suspend", map[string]any{"execution_id": "R1:1:1", "execute_after": 1000, "stream_wait": map[string]any{"stream_id": "R2:1_0", "sequence": 3}})
	suspend := f.handler.next(t, "Suspend")
	if *suspend[1].(*int64) != 1000 || *suspend[2].(*adapter.StreamWait) != (adapter.StreamWait{StreamID: "R2:1_0", Sequence: 3}) || suspend[3].(*adapter.CatalogWait) != nil {
		t.Errorf("suspend: %v", suspend)
	}

	x.Call(t, "persist_asset", map[string]any{
		"execution_id": "R1:1:1",
		"paths":        map[string]any{"dir/a.txt": "/tmp/a.txt"},
		"metadata":     map[string]any{"name": "results"},
		"entries":      map[string]any{"b.txt": []any{"key", 3, map[string]any{}}},
	})
	persist := f.handler.next(t, "PersistAsset")
	if !reflect.DeepEqual(persist[1], map[string]string{"dir/a.txt": "/tmp/a.txt"}) ||
		persist[2].(map[string]any)["name"] != "results" ||
		len(persist[3].(map[string][]any)["b.txt"]) != 3 {
		t.Errorf("persist: %v", persist)
	}
}

// A suspension can schedule the successor straight away, so what's
// buffered is landed first.
func TestCheckpointsAreFlushedBeforeSuspending(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Call(t, "suspend", map[string]any{"execution_id": "R1:1:1"})
	f.mustSequence(t, "FlushCheckpoints", "Suspend")
}

func TestNotificationsArePassedOn(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Send("log", map[string]any{
		"execution_id": "R1:1:1", "level": 4, "template": "{x}",
		"values": map[string]any{"x": map[string]any{"type": "inline", "format": "json", "value": 1}},
	})
	logged := f.handler.next(t, "RecordLog")
	if logged[1] != 4 || *logged[2].(*string) != "{x}" || logged[3].(map[string]*adapter.Value)["x"].Value != 1.0 {
		t.Errorf("log: %v", logged)
	}

	x.Send("define_metric", map[string]any{"execution_id": "R1:1:1", "key": "loss", "definition": map[string]any{"units": "x"}})
	defined := f.handler.next(t, "DefineMetric")
	if defined[1] != "loss" || defined[2].(map[string]any)["units"] != "x" {
		t.Errorf("define_metric: %v", defined)
	}

	x.Send("metric", map[string]any{"execution_id": "R1:1:1", "key": "loss", "value": 0.5, "at": 2})
	recorded := f.handler.next(t, "RecordMetric")
	if recorded[1] != "loss" || recorded[2] != 0.5 || *recorded[3].(*float64) != 2 {
		t.Errorf("metric: %v", recorded)
	}

	x.Send("register_group", map[string]any{"execution_id": "R1:1:1", "group_id": 1, "name": "batch", "concurrency": 3})
	group := f.handler.next(t, "RegisterGroup")
	if group[1] != 1 || *group[2].(*string) != "batch" || group[3] != 3 {
		t.Errorf("register_group: %v", group)
	}

	x.Send("stream_close", map[string]any{
		"execution_id": "R1:1:1", "index": 1,
		"error": map[string]any{"type": "E", "message": "m", "traceback": "tb"},
	})
	closed := f.handler.next(t, "StreamClose")
	if closed[1] != 1 || *closed[2].(*adapter.StreamCloseError) != (adapter.StreamCloseError{Type: "E", Message: "m", Traceback: "tb"}) || closed[3].(*string) != nil {
		t.Errorf("stream_close: %v", closed)
	}

	x.Send("stream_subscribe", map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 2, "stream_id": "R2:1_0", "from_sequence": 0, "prefetch": 16,
		"stride": map[string]any{"start": 1, "stop": nil, "step": 2},
	})
	subscribed := f.handler.next(t, "StreamSubscribe")
	if subscribed[1] != 2 || subscribed[2] != "R2:1_0" || subscribed[3] != 0 || subscribed[5] != 16 ||
		!reflect.DeepEqual(subscribed[4], map[string]any{"start": 1.0, "stop": nil, "step": 2.0}) {
		t.Errorf("stream_subscribe: %v", subscribed)
	}

	x.Send("stream_ack", map[string]any{"execution_id": "R1:1:1", "subscription_id": 2, "count": 5, "sequence": 9})
	acked := f.handler.next(t, "StreamAck")
	if acked[1] != 2 || acked[2] != 5 || acked[3] != 9 {
		t.Errorf("stream_ack: %v", acked)
	}

	x.Send("stream_unsubscribe", map[string]any{"execution_id": "R1:1:1", "subscription_id": 2})
	if unsubscribed := f.handler.next(t, "StreamUnsubscribe"); unsubscribed[1] != 2 {
		t.Errorf("stream_unsubscribe: %v", unsubscribed)
	}
}

// Aborting kills the process. The engine already knows how the execution
// ended, so nothing is reported but its termination.
func TestAbortKillsTheProcessWithoutReportingAnError(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	if err := f.pool.Abort("R1:1:1"); err != nil {
		t.Fatal(err)
	}
	x.WaitStopped(t)
	f.handler.next(t, "NotifyTerminated")
	if n := f.handler.count("ReportError"); n != 0 {
		t.Errorf("expected no error for an aborted execution, got %d", n)
	}
	// Aborting what isn't running is harmless.
	if err := f.pool.Abort("R9:1:1"); err != nil {
		t.Fatal(err)
	}
}

func TestPushReachesTheProcessRunningTheExecution(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	if err := f.pool.PushToExecutor("R1:1:1", "stream_demand", map[string]any{"execution_id": "R1:1:1", "index": 0, "n": 2}); err != nil {
		t.Fatal(err)
	}
	demand := x.Expect(t, "stream_demand")
	assertJSON(t, demand.Params, `{"execution_id":"R1:1:1","index":0,"n":2}`)

	// One for an execution that isn't running goes nowhere.
	if err := f.pool.PushToExecutor("R9:1:1", "stream_demand", map[string]any{}); err != nil {
		t.Fatal(err)
	}
}

// The ready message's version has to match the CLI's, unless either side
// is a development build.
func TestProcessReportingAnotherProtocolVersionIsRefused(t *testing.T) {
	previous := version.Version
	version.Version = "0.13.2"
	t.Cleanup(func() { version.Version = previous })

	cases := []struct {
		name  string
		ready string
		want  string
	}{
		{"matching", `{"method":"ready","params":{"version":"0.13"}}`, ""},
		{"development", `{"method":"ready","params":{"version":"dev"}}`, ""},
		{"mismatched", `{"method":"ready","params":{"version":"0.12"}}`, "adapter version mismatch: CLI expects protocol version 0.13, but the adapter reports 0.12"},
		{"without a version", `{"method":"ready"}`, "did not send a protocol version"},
		{"something else first", `{"method":"log","params":{}}`, "expected ready message, got log"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := startPool(t, 0)
			f.adapter.AnnounceVersion(nil)
			done := make(chan error, 1)
			go func() {
				done <- f.pool.Execute(context.Background(), "R1:1:1", "m", "t", nil, 0, nil, nil)
			}()
			f.adapter.WaitSpawned(t, 1)
			f.adapter.Spawned()[0].SendLine(c.ready)
			if c.want == "" {
				f.adapter.NextExecute(t)
				if err := <-done; err != nil {
					t.Fatalf("expected the process to be accepted, got %v", err)
				}
				return
			}
			err := <-done
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("expected %q, got %v", c.want, err)
			}
		})
	}
}

func TestStoppedPoolRefusesExecutions(t *testing.T) {
	f := startPool(t, 1)
	_ = f.pool.Stop()
	if err := f.pool.Execute(context.Background(), "R1:1:1", "m", "t", nil, 0, nil, nil); err == nil {
		t.Fatal("expected a stopped pool to refuse an execution")
	}
}

// Draining stops the warm processes and waits for what's running, which
// can still be added to.
func TestDrainWaitsForWhatsRunning(t *testing.T) {
	f := startPool(t, 1)
	f.adapter.WaitSpawned(t, 1)
	warm := f.adapter.Spawned()[0]

	remaining := make(chan int, 1)
	x := f.execute(t, "R1:1:1", 0)
	go func() { remaining <- f.pool.Drain(context.Background(), 0) }()

	y := f.execute(t, "R1:2:1", 0)
	if x != warm || y == warm {
		t.Fatal("expected the first execution to take the warm process, and the second a new one")
	}
	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1"})
	x.Exit()
	f.handler.next(t, "NotifyTerminated")
	select {
	case n := <-remaining:
		t.Fatalf("the drain ended with %d still running", n)
	case <-time.After(20 * time.Millisecond):
	}
	y.Send("execution_result", map[string]any{"execution_id": "R1:2:1"})
	y.Exit()
	if n := <-remaining; n != 0 {
		t.Fatalf("expected nothing left running, got %d", n)
	}
	// Nothing more is warmed while draining.
	if n := len(f.adapter.Spawned()); n != 2 {
		t.Fatalf("expected no process to be warmed while draining, got %d in all", n)
	}
}

func TestDrainGivesUpAfterItsTimeout(t *testing.T) {
	f := startPool(t, 1)
	f.execute(t, "R1:1:1", 0)
	if n := f.pool.Drain(context.Background(), 20*time.Millisecond); n != 1 {
		t.Fatalf("expected one execution still running, got %d", n)
	}
}

func assertJSON(t *testing.T, got json.RawMessage, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("decoding %s: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("decoding %s: %v", want, err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("got %s, want %s", got, want)
	}
}

// A process that exits on its own once it has reported is reaped, not left
// a zombie holding its pipes open, one per execution, for the life of the
// worker.
func TestProcessThatExitsAfterItsResultIsReaped(t *testing.T) {
	f := startPool(t, 1)
	x := f.execute(t, "R1:1:1", 0)

	x.Send("execution_result", map[string]any{"execution_id": "R1:1:1"})
	x.Exit()
	f.handler.next(t, "NotifyTerminated")

	// Reaping happens before the termination is reported, so the process
	// is gone by now, rather than lingering as a zombie.
	if stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", x.PID)); err == nil {
		t.Fatalf("expected process %d to have been reaped, but it's still there: %s", x.PID, stat)
	}
}

// A process that exits before it's ready isn't kept warm, and doesn't
// stop the pool starting: the next execution gets a process of its own.
func TestProcessThatExitsWhileWarmingIsPassedOver(t *testing.T) {
	adp := workertest.NewAdapter(t)
	t.Setenv("TMPDIR", t.TempDir())
	adp.AnnounceVersion(nil)
	p := NewPool(adp.CommandAdapter(), 1, newRecordingHandler(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { _ = p.Stop() })

	started := make(chan error, 1)
	go func() { started <- p.Start(context.Background()) }()
	adp.WaitSpawned(t, 1)
	adp.Spawned()[0].Exit()
	select {
	case err := <-started:
		if err != nil {
			t.Fatalf("expected the pool to start, got %v", err)
		}
	case <-time.After(workertest.Wait):
		t.Fatal("the pool didn't start")
	}

	dev := "dev"
	adp.AnnounceVersion(&dev)
	if err := p.Execute(context.Background(), "R1:1:1", "m", "t", nil, 0, nil, nil); err != nil {
		t.Fatal(err)
	}
	x := adp.NextExecute(t)
	if x == adp.Spawned()[0] || len(adp.Spawned()) != 2 {
		t.Fatalf("expected the execution to go to a new process, of %d", len(adp.Spawned()))
	}
}
