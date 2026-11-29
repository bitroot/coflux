package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/enginetest"
	logclient "github.com/bitroot/coflux/cli/internal/log"
	"github.com/coder/websocket"
)

// logsEngine is a fake engine with the captured run (whose first attempt
// failed and was retried) and its logs.
func logsEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/Rybc", fixture(t, "run"))
	engine.Reply("GET", "/logs", fixture(t, "logs"))
	return engine
}

func TestLogsAreLabelledByTheExecutionTheyCameFrom(t *testing.T) {
	engine := logsEngine(t)

	got := lines(mustRunCLI(t, engine, "logs", "Rybc"))
	// The run topic expands only the latest attempt, but every attempt's
	// logs are labelled with its step and attempt.
	want := []string{
		"-- 2026-11-29 UTC --",
		"test/main 1:1",
		"20:38:32.847 INFO   starting map[id:42]",
		"20:38:32.847 WARN   careful",
		"test/main 1:2",
		"20:38:33.321 INFO   done",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	query := engine.Only("GET", "/logs").Query
	if query.Get("run") != "Rybc" || query.Get("workspaces") != capturedWorkspace || query.Has("execution") || query.Has("from") {
		t.Errorf("query = %v", query)
	}
}

func TestLogsCanBeOfOneExecution(t *testing.T) {
	tests := []struct {
		name    string
		attempt string
		want    string
	}{
		// Only the latest attempt is under "executions".
		{"the latest attempt", "Rybc:1:2", "Rybc:1:2"},
		{"an earlier attempt", "Rybc:1:1", "Rybc:1:1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := logsEngine(t)
			mustRunCLI(t, engine, "logs", "Rybc", tt.attempt, "--from", "1700000000000")
			query := engine.Only("GET", "/logs").Query
			if query.Get("execution") != tt.want || query.Get("from") != "1700000000000" {
				t.Errorf("query = %v", query)
			}
		})
	}
}

func TestLogsOfAnExecutionThatIsntThereAreAnError(t *testing.T) {
	tests := []struct {
		arg     string
		wantErr string
	}{
		{"Rybc", `invalid step:attempt format "Rybc" (expected step-id:attempt)`},
		{"Rybc:9:1", `step "Rybc:9" not found in run`},
		{"Rybc:1:7", `attempt 7 not found for step "Rybc:1"`},
	}
	for _, tt := range tests {
		engine := logsEngine(t)
		run := runCLI(t, engine, "logs", "Rybc", tt.arg)
		if run.err == nil || run.err.Error() != tt.wantErr {
			t.Errorf("%s: err = %v, want %q", tt.arg, run.err, tt.wantErr)
		}
		if len(engine.Received("GET", "/logs")) != 0 {
			t.Errorf("%s: asked for logs anyway", tt.arg)
		}
	}
}

func TestLogsAsJSONAreInTimeOrder(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/Rybc", fixture(t, "run"))
	// An engine may give them in the order they arrived.
	engine.Reply("GET", "/logs", map[string]any{"cursor": "c", "logs": []any{
		map[string]any{"executionId": "Rybc:1:2", "timestamp": 2, "level": 2, "template": "second"},
		map[string]any{"executionId": "Rybc:1:1", "timestamp": 1, "level": 2, "template": "first"},
	}})

	var got logclient.QueryResult
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "logs", "Rybc", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Logs) != 2 || got.Logs[0].Template != "first" || got.Logs[1].Template != "second" || got.Cursor != "c" {
		t.Errorf("output = %+v", got)
	}
}

func TestLogsOfARunThatIsntThereAreAnError(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "logs", "Rnope")
	if run.err == nil || run.err.Error() != "failed to get run: not_found" {
		t.Errorf("err = %v", run.err)
	}
}

func TestFollowedLogsArePrintedAsTheyCome(t *testing.T) {
	entries := fixture(t, "logs")["logs"].([]any)
	serve := func(engine *enginetest.Engine) {
		engine.HandleFunc("/logs", func(w http.ResponseWriter, r *http.Request) {
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"v1"}})
			if err != nil {
				return
			}
			// The history in two pages, the second only once asked for,
			// then something live.
			write := func(frame []any) {
				data, _ := json.Marshal(frame)
				_ = conn.Write(r.Context(), websocket.MessageText, data)
			}
			write([]any{0, entries[:1], true})
			if _, msg, err := conn.Read(r.Context()); err != nil || string(msg) != "next" {
				t.Errorf("asked for the next page with %q, %v", msg, err)
			}
			write([]any{0, entries[1:2], false})
			write([]any{1, entries[2:]})
			_ = conn.Close(websocket.StatusNormalClosure, "")
		})
	}

	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/Rybc", fixture(t, "run"))
	serve(engine)
	got := lines(mustRunCLI(t, engine, "logs", "Rybc", "--follow"))
	want := []string{
		"-- 2026-11-29 UTC --",
		"test/main 1:1",
		"20:38:32.847 INFO   starting map[id:42]",
		"20:38:32.847 WARN   careful",
		"test/main 1:2",
		"20:38:33.321 INFO   done",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	engine = capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/Rybc", fixture(t, "run"))
	serve(engine)
	out := mustRunCLI(t, engine, "logs", "Rybc", "-f", "-o", "json")
	var templates []string
	for _, line := range lines(out) {
		var entry logclient.LogEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		templates = append(templates, entry.Template)
	}
	if want := []string{"starting {x}", "careful", "done"}; !slices.Equal(templates, want) {
		t.Errorf("templates = %v, want %v", templates, want)
	}
}

func TestInterpolateTemplate(t *testing.T) {
	raw := func(data any, references ...any) map[string]any {
		return map[string]any{"type": "raw", "data": data, "references": references}
	}
	tests := []struct {
		name       string
		template   string
		values     map[string]any
		want       string
		wantExtras map[string]string
	}{
		{"no values", "plain {x}", nil, "plain {x}", nil},
		{"placeholders", "{n} of {name}", map[string]any{"n": raw(3.0), "name": raw("x")}, `3 of "x"`, nil},
		{"repeated", "{a}{a}", map[string]any{"a": raw(true)}, "TrueTrue", nil},
		{"left over", "done", map[string]any{"took": raw(1.5), "ok": raw(nil)}, "done", map[string]string{"took": "1.5", "ok": "None"}},
		{"a dict", "{d}", map[string]any{"d": raw(map[string]any{"type": "dict", "items": []any{"id", 42.0}})}, "{\n  \"id\" ↦ 42\n}", nil},
		{"a blob", "{b}", map[string]any{"b": map[string]any{"type": "blob", "key": "k", "size": 2048.0}}, "<blob (2.0KiB)>", nil},
		{"an asset", "{a}", map[string]any{"a": raw(ref(0), map[string]any{"type": "asset", "name": "out", "totalCount": 2.0, "totalSize": 10.0})}, `<asset "out" (2 files, 10 bytes)>`, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, extras := interpolateTemplate(tt.template, tt.values, false)
			if got != tt.want || !reflect.DeepEqual(extras, tt.wantExtras) {
				t.Errorf("got %q, %v, want %q, %v", got, extras, tt.want, tt.wantExtras)
			}
		})
	}
}

func TestLogEntriesInColourStillSayWhatAndWhen(t *testing.T) {
	labels := map[string]executionLabel{"R:1:1": {Target: "m/t", StepNum: "1", Attempt: "1"}}
	entry := logclient.LogEntry{ExecutionID: "R:1:1", Timestamp: 1795984712847, Level: 5, Template: "failed {n}",
		Values: map[string]any{"n": map[string]any{"type": "raw", "data": 2.0}, "extra": map[string]any{"type": "raw", "data": "x"}}}
	out, _ := captureOutput(t, "", func() {
		state := printLogEntry(entry, labels, true, logState{})
		// The same execution on the same day isn't announced again.
		printLogEntry(entry, labels, true, state)
	})
	plain := stripAnsi(out)
	want := "── 2026-11-29 UTC ──\nm/t 1:1\n20:38:32.847 • failed 2  extra=\"x\"\n20:38:32.847 • failed 2  extra=\"x\"\n"
	if plain != want {
		t.Errorf("output = %q, want %q", plain, want)
	}
	if !strings.Contains(out, colorBrightRed+"•") {
		t.Errorf("an error isn't marked as one: %q", out)
	}
}
