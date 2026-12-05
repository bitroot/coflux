package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

// submitEngine is a fake engine with the captured workflow, which has a
// retry limit, stream settings, a timeout, and a parameter with a default.
func submitEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/workflows/test/main", fixture(t, "workflow"))
	engine.Reply("POST", "/api/submit_workflow", fixture(t, "submit_workflow"))
	return engine
}

func TestSubmitAppliesTheWorkflowsSettings(t *testing.T) {
	engine := submitEngine(t)
	if got := mustRunCLI(t, engine, "submit", "test/main", "1", "--no-wait"); got != "Workflow submitted (run: R45Q).\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/submit_workflow").JSON(t)
	want := map[string]any{
		"workspaceId": capturedWorkspace,
		"module":      "test",
		"target":      "main",
		// The second argument's default is filled in.
		"arguments": []any{[]any{"json", "1"}, []any{"json", "2"}},
		"waitFor":   []any{},
		"cache":     nil,
		"defer":     nil,
		"retries":   map[string]any{"limit": float64(1), "backoffMinMs": float64(0), "backoffMaxMs": float64(0)},
		"requires":  map[string]any{},
		"memo":      false,
		"timeoutMs": float64(60000),
		"streams":   map[string]any{"buffer": float64(5), "timeoutMs": float64(1000)},
	}
	if !reflect.DeepEqual(body, want) {
		got, _ := json.MarshalIndent(body, "", "  ")
		t.Errorf("request:\n%s", got)
	}
}

func TestSubmitCarriesEveryWorkflowSetting(t *testing.T) {
	engine := capturedEngine(t)
	workflow := fixture(t, "workflow")
	workflow["configuration"] = map[string]any{
		"waitFor":     []any{0.0},
		"cache":       map[string]any{"params": true, "maxAgeMs": 1000.0, "namespace": nil, "version": "v2"},
		"defer":       map[string]any{"params": []any{0.0}},
		"delayMs":     500.0,
		"retries":     nil,
		"recurrent":   true,
		"timeoutMs":   0.0,
		"requires":    map[string]any{"gpu": []any{"A100"}},
		"memo":        true,
		"streams":     nil,
		"concurrency": map[string]any{"limit": 2.0, "params": nil, "namespace": "n"},
	}
	engine.Topic("workspaces/"+capturedWorkspace+"/workflows/test/main", workflow)
	engine.Reply("POST", "/api/submit_workflow", fixture(t, "submit_workflow"))

	mustRunCLI(t, engine, "submit", "test/main", "1", "3", "--no-wait")
	body := engine.Only("POST", "/api/submit_workflow").JSON(t)
	want := map[string]any{
		"workspaceId": capturedWorkspace, "module": "test", "target": "main",
		"arguments":   []any{[]any{"json", "1"}, []any{"json", "3"}},
		"waitFor":     []any{0.0},
		"cache":       map[string]any{"params": true, "maxAgeMs": 1000.0, "namespace": nil, "version": "v2"},
		"defer":       map[string]any{"params": []any{0.0}},
		"delayMs":     500.0,
		"retries":     nil,
		"recurrent":   true,
		"requires":    map[string]any{"gpu": []any{"A100"}},
		"memo":        true,
		"concurrency": map[string]any{"limit": 2.0, "params": nil, "namespace": "n"},
	}
	if !reflect.DeepEqual(body, want) {
		got, _ := json.MarshalIndent(body, "", "  ")
		t.Errorf("request:\n%s", got)
	}
}

func TestSubmitFlagsOverrideTheWorkflow(t *testing.T) {
	tests := []struct {
		name  string
		flags []string
		want  map[string]any
	}{
		{"requires", []string{"--requires", "gpu:A100,gpu:H100", "--requires", "region:eu"},
			map[string]any{"requires": map[string]any{"gpu": []any{"A100", "H100"}, "region": []any{"eu"}}}},
		{"no requires", []string{"--no-requires"}, map[string]any{"requires": map[string]any{}}},
		{"memo", []string{"--memo"}, map[string]any{"memo": true}},
		{"no memo", []string{"--no-memo"}, map[string]any{"memo": false}},
		{"delay", []string{"--delay", "5m"}, map[string]any{"delayMs": float64(300000)}},
		{"no retries", []string{"--retries", "0"}, map[string]any{"retries": nil}},
		{"retries", []string{"--retries", "2"}, map[string]any{"retries": map[string]any{"limit": float64(2), "backoffMinMs": float64(0), "backoffMaxMs": float64(0)}}},
		{"an idempotency key", []string{"--idempotency-key", "k1"}, map[string]any{"idempotencyKey": "k1"}},
		{"a catalog", []string{"--catalog", "models/m@2"}, map[string]any{"catalog": "models/m@2"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := submitEngine(t)
			mustRunCLI(t, engine, append([]string{"submit", "test/main", "1", "--no-wait"}, tt.flags...)...)
			body := engine.Only("POST", "/api/submit_workflow").JSON(t)
			for key, want := range tt.want {
				if got, ok := body[key]; !ok || !reflect.DeepEqual(got, want) {
					t.Errorf("%s = %v, want %v", key, got, want)
				}
			}
		})
	}
}

func TestSubmitRefusesContradictoryFlags(t *testing.T) {
	for _, flags := range [][]string{{"--memo", "--no-memo"}, {"--requires", "a:b", "--no-requires"}} {
		engine := submitEngine(t)
		run := runCLI(t, engine, append([]string{"submit", "test/main", "--no-wait"}, flags...)...)
		if run.err == nil || !strings.Contains(run.err.Error(), "were all set") {
			t.Errorf("%v: err = %v", flags, run.err)
		}
		if len(engine.Received("POST", "/api/submit_workflow")) != 0 {
			t.Errorf("%v: submitted anyway", flags)
		}
	}
}

func TestSubmitAsJSONWithoutWaitingIsTheIDs(t *testing.T) {
	engine := submitEngine(t)
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "submit", "test/main", "1", "--no-wait", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, fixture(t, "submit_workflow")) {
		t.Errorf("output = %v", got)
	}
}

func TestSubmitWaitsForTheResult(t *testing.T) {
	done := runTopic(map[string]any{"type": "value", "value": map[string]any{"type": "raw", "data": "x"}})

	engine := submitEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R45Q", runTopic(nil), done)
	if got := mustRunCLI(t, engine, "submit", "test/main", "1"); got != "R45Q\n" {
		t.Errorf("output = %q, want the run's id", got)
	}
}

// As JSON, what it prints without waiting, and the result, as `runs result -o
// json` gives it, from the execution it gives: here a retry.
func TestSubmitAsJSONIsTheIDsAndTheResult(t *testing.T) {
	result := map[string]any{"type": "value", "value": map[string]any{"type": "raw", "data": "x"}}
	retried := map[string]any{"steps": map[string]any{
		"R45Q:1": map[string]any{
			"module": "test", "target": "main", "parentId": nil, "stepNumber": float64(1),
			"attempts": map[string]any{
				"1": map[string]any{"executionId": "R45Q:1:1"},
				"2": map[string]any{"executionId": "R45Q:1:2"},
			},
			"executions": map[string]any{
				"2": map[string]any{"executionId": "R45Q:1:2", "assignedAt": float64(2), "result": result},
			},
		},
	}}
	engine := submitEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R45Q", retried)
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "submit", "test/main", "1", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"runId": "R45Q", "stepId": "R45Q:1", "executionId": "R45Q:1:2", "result": result}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("output = %v, want %v", got, want)
	}

	engine = capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R45Q", retried)
	var fetched any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "runs", "result", "R45Q", "-o", "json")), &fetched); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fetched, got["result"]) {
		t.Errorf("runs result gives %v, submit %v", fetched, got["result"])
	}
}

func TestSubmitOfWhatIsntAWorkflowIsAnError(t *testing.T) {
	tests := []struct {
		target  string
		wantErr string
	}{
		{"main", "invalid target format: expected 'module/target', got 'main'"},
		{"test/nope", "failed to get workflow: not_found"},
	}
	for _, tt := range tests {
		engine := submitEngine(t)
		run := runCLI(t, engine, "submit", tt.target, "--no-wait")
		if run.err == nil || run.err.Error() != tt.wantErr {
			t.Errorf("%s: err = %v, want %q", tt.target, run.err, tt.wantErr)
		}
		if len(engine.Received("POST", "/api/submit_workflow")) != 0 {
			t.Errorf("%s: submitted anyway", tt.target)
		}
	}
}

func TestSubmitReportsTheEnginesRefusal(t *testing.T) {
	engine := submitEngine(t)
	engine.Fail("POST", "/api/submit_workflow", http.StatusBadRequest, fixture(t, "error_bad_request"))
	run := runCLI(t, engine, "submit", "test/main", "{bad", "--no-wait")
	if want := "failed to submit workflow: bad_request\n  arguments.0: not_json"; run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v, want %q", run.err, want)
	}

	engine = submitEngine(t)
	engine.Fail("POST", "/api/submit_workflow", http.StatusForbidden,
		map[string]any{"error": "held", "details": map[string]any{"reason": "quota_exceeded"}})
	run = runCLI(t, engine, "submit", "test/main", "1", "--no-wait")
	if want := "failed to submit workflow: held\n  reason: quota_exceeded"; run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v, want %q", run.err, want)
	}
}

func TestSubmitToAWorkspaceThatIsntThereMakesIt(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/create_workspace", fixture(t, "create_workspace"))
	engine.Topic("workspaces/WxQk/workflows/test/main", fixture(t, "workflow"))
	engine.Reply("POST", "/api/submit_workflow", fixture(t, "submit_workflow"))

	mustRunCLI(t, engine, "submit", "test/main", "1", "--no-wait", "-w", "staging")
	if body := engine.Only("POST", "/api/submit_workflow").JSON(t); body["workspaceId"] != "WxQk" {
		t.Errorf("request = %v", body)
	}
}

func TestPadArguments(t *testing.T) {
	params := []any{
		map[string]any{"name": "a", "default": nil},
		map[string]any{"name": "b", "default": "2"},
		map[string]any{"name": "c", "default": `"x"`},
	}
	json := func(values ...string) [][]any {
		var args [][]any
		for _, v := range values {
			args = append(args, []any{"json", v})
		}
		return args
	}
	tests := []struct {
		name       string
		args       [][]any
		parameters any
		want       [][]any
	}{
		{"omitted defaults are filled in", json("1"), params, json("1", "2", `"x"`)},
		{"explicit values are kept", json("1", "5", `"y"`), params, json("1", "5", `"y"`)},
		// Nothing after a parameter without a default can be positioned.
		{"stops at one without a default", nil, params, nil},
		{"no parameters known", json("1"), nil, json("1")},
		{"more given than declared", json("1", "2", "3", "4"), params, json("1", "2", "3", "4")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := padArguments(tt.args, tt.parameters); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("padArguments() = %v, want %v", got, tt.want)
			}
		})
	}
}
