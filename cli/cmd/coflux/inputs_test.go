package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

func inputsEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	topic := fixture(t, "inputs")
	// One that something is waiting on, in another run.
	topic["Rxyz/i1"] = map[string]any{
		"active": true, "createdAt": float64(1795984715000), "requires": map[string]any{"role": []any{"ops"}},
		"response": nil, "runId": "Rxyz", "title": nil,
	}
	engine.Topic("workspaces/"+capturedWorkspace+"/inputs", topic)
	return engine
}

func TestInputsListShowsWhatIsPending(t *testing.T) {
	engine := inputsEngine(t)
	got := lines(mustRunCLI(t, engine, "inputs", "list"))
	want := []string{
		"ID       Title  Run   Requires  Created",
		"Rxyz/i1  -      Rxyz  role:ops  2026-11-29 20:38:35 UTC",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestInputsListCanShowEveryRecentInput(t *testing.T) {
	engine := inputsEngine(t)
	got := lines(mustRunCLI(t, engine, "inputs", "list", "--all", "--run", "Rybc"))
	// Newest first, each as it stands.
	want := []string{
		"ID       Title  Run   Requires  Created                  State",
		"Rybc/i2  -      Rybc            2026-11-29 20:38:34 UTC  responded",
		"Rybc/i1  Name   Rybc            2026-11-29 20:38:34 UTC  inactive",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestInputsListSaysWhenThereIsNothing(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/inputs", fixture(t, "inputs"))
	if got := mustRunCLI(t, engine, "inputs", "list"); got != "No pending inputs.\n" {
		t.Errorf("output = %q", got)
	}
	if got := mustRunCLI(t, engine, "inputs", "list", "--all", "--run", "Rother"); got != "No inputs.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestInputsListAsJSONIsTheFilteredTopic(t *testing.T) {
	engine := inputsEngine(t)
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "inputs", "list", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got["Rxyz/i1"] == nil {
		t.Errorf("output = %v", got)
	}
}

func TestInputState(t *testing.T) {
	tests := []struct {
		entry map[string]any
		want  string
	}{
		{map[string]any{"response": map[string]any{"type": "value"}}, "responded"},
		{map[string]any{"response": map[string]any{"type": "dismissed"}}, "dismissed"},
		{map[string]any{"response": map[string]any{"type": "cancelled"}}, "cancelled"},
		{map[string]any{"response": nil, "active": true}, "pending"},
		{map[string]any{"response": nil, "active": false}, "inactive"},
	}
	for _, tt := range tests {
		if got := inputState(tt.entry); got != tt.want {
			t.Errorf("inputState(%v) = %q, want %q", tt.entry, got, tt.want)
		}
	}
}

func TestInputsInspectShowsThePromptAndResponse(t *testing.T) {
	tests := []struct {
		fixture string
		want    string
	}{
		{"get_input_pending", "Input: Rybc/i1\n" +
			"Created: 2026-11-29 20:38:34 UTC\n" +
			"\nPrompt: What is your name?\n" +
			"Schema:\n  {\n    \"type\": \"string\"\n  }\n" +
			"\nStatus: pending\n"},
		{"get_input_answered", "Input: Rybc/i1\n" +
			"Key: approve\n" +
			"Created: 2026-11-29 20:38:34 UTC\n" +
			"\nPrompt: Approve?\n" +
			"\nStatus: value\n" +
			"Responded: 2026-11-29 20:38:34 UTC\n" +
			"Value:\n  true\n"},
	}
	for _, tt := range tests {
		t.Run(tt.fixture, func(t *testing.T) {
			engine := capturedEngine(t)
			engine.Reply("POST", "/api/get_input", fixture(t, tt.fixture))
			if got := mustRunCLI(t, engine, "inputs", "inspect", "Rybc/i1"); got != tt.want {
				t.Errorf("output:\n%s\nwant:\n%s", got, tt.want)
			}
			if body := engine.Only("POST", "/api/get_input").JSON(t); body["inputId"] != "Rybc/i1" {
				t.Errorf("request = %v", body)
			}
		})
	}
}

func TestInputsInspectAsJSONIsWhatTheEngineSaid(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_input", fixture(t, "get_input_answered"))
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "inputs", "inspect", "Rybc/i2", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, fixture(t, "get_input_answered")) {
		t.Errorf("output = %v", got)
	}
}

func TestInputsInspectOfAnInputThatIsntThereIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/get_input", http.StatusNotFound, fixture(t, "error_not_found"))
	run := runCLI(t, engine, "inputs", "inspect", "Rybc/i9")
	if run.err == nil || run.err.Error() != "not_found" {
		t.Errorf("err = %v", run.err)
	}
}

func TestInputsRespondSendsTheValue(t *testing.T) {
	tests := []struct {
		value string
		want  any
	}{
		{`"Ada"`, "Ada"},
		{`{"ok": true}`, map[string]any{"ok": true}},
		// Null is a response, not the lack of one.
		{"null", nil},
	}
	for _, tt := range tests {
		engine := capturedEngine(t)
		engine.Handle("POST", "/api/respond_input", enginetest.Response{Status: http.StatusNoContent})
		if got := mustRunCLI(t, engine, "inputs", "respond", "Rybc/i1", tt.value); got != "Input 'Rybc/i1' responded.\n" {
			t.Errorf("output = %q", got)
		}
		body := engine.Only("POST", "/api/respond_input").JSON(t)
		if value, ok := body["value"]; !ok || !reflect.DeepEqual(value, tt.want) || body["inputId"] != "Rybc/i1" {
			t.Errorf("%s: request = %v", tt.value, body)
		}
	}

	engine := capturedEngine(t)
	engine.Handle("POST", "/api/respond_input", enginetest.Response{Status: http.StatusNoContent})
	if got := mustRunCLI(t, engine, "inputs", "respond", "Rybc/i1", "1", "-o", "json"); got != "{\n  \"responded\": true\n}\n" {
		t.Errorf("output = %q", got)
	}
}

func TestInputsRespondRefusesWhatIsntJSON(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "inputs", "respond", "Rybc/i1", "Ada")
	if run.err == nil || !strings.HasPrefix(run.err.Error(), "invalid JSON value") {
		t.Errorf("err = %v", run.err)
	}
	if len(engine.Requests()) != 0 {
		t.Errorf("asked the engine anyway")
	}
}

func TestInputsRespondReportsAValueThatDoesntFit(t *testing.T) {
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/respond_input", http.StatusBadRequest,
		map[string]any{"error": "bad_request", "details": map[string]any{"value": "validation_failed"}})
	run := runCLI(t, engine, "inputs", "respond", "Rybc/i1", "1")
	if run.err == nil || run.err.Error() != "bad_request\n  value: validation_failed" {
		t.Errorf("err = %v", run.err)
	}
}

func TestInputsDismiss(t *testing.T) {
	for _, output := range []string{"", "json"} {
		engine := capturedEngine(t)
		engine.Handle("POST", "/api/dismiss_input", enginetest.Response{Status: http.StatusNoContent})
		args := []string{"inputs", "dismiss", "Rybc/i1"}
		want := "Input 'Rybc/i1' dismissed.\n"
		if output != "" {
			args = append(args, "-o", output)
			want = "{\n  \"dismissed\": true\n}\n"
		}
		if got := mustRunCLI(t, engine, args...); got != want {
			t.Errorf("output = %q, want %q", got, want)
		}
		if body := engine.Only("POST", "/api/dismiss_input").JSON(t); !reflect.DeepEqual(body, map[string]any{"inputId": "Rybc/i1"}) {
			t.Errorf("request = %v", body)
		}
	}
}

func TestFormatMillisKeepsTheTimeOfDay(t *testing.T) {
	if got := formatMillis(1795984714878); got != "2026-11-29 20:38:34 UTC" {
		t.Errorf("formatMillis() = %q", got)
	}
}
