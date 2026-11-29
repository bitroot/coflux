package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

func TestLatestExecutionIsTheHighestAttempt(t *testing.T) {
	step := map[string]any{"executions": map[string]any{
		"2":  map[string]any{"executionId": "R:1:2"},
		"9":  map[string]any{"executionId": "R:1:9"},
		"10": map[string]any{"executionId": "R:1:10"},
	}}
	if got := latestExecution(step); got["executionId"] != "R:1:10" {
		t.Errorf("latestExecution() = %v, want attempt 10", got)
	}
	if got := latestExecution(map[string]any{}); got != nil {
		t.Errorf("latestExecution() of a step with none = %v", got)
	}
}

// retriedRunEngine is a fake engine with the captured run, whose first attempt
// failed and was retried, as the run topic shows it and as the execution
// topic shows the first attempt.
func retriedRunEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/Rybc", fixture(t, "run"))
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/Rybc/executions/Rybc:1:1", fixture(t, "run_execution_1"))
	return engine
}

func TestRunsResultIsOfTheTargetGiven(t *testing.T) {
	run := fixture(t, "run")
	first := fixture(t, "run_execution_1")
	resultOf := func(topic map[string]any, step, attempt string) any {
		s := topic["steps"].(map[string]any)[step].(map[string]any)
		return s["executions"].(map[string]any)[attempt].(map[string]any)["result"]
	}
	tests := []struct {
		target string
		want   any
	}{
		{"Rybc", resultOf(run, "Rybc:1", "2")},
		{"Rybc:1", resultOf(run, "Rybc:1", "2")},
		{"Rybc:1:2", resultOf(run, "Rybc:1", "2")},
		// The run topic expands only the latest attempt.
		{"Rybc:1:1", resultOf(first, "Rybc:1", "1")},
	}
	for _, tt := range tests {
		t.Run(tt.target, func(t *testing.T) {
			engine := retriedRunEngine(t)
			var got any
			if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "runs", "result", tt.target, "-o", "json")), &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("result = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRunsResultPrintsATraceback(t *testing.T) {
	engine := retriedRunEngine(t)
	got := mustRunCLI(t, engine, "runs", "result", "Rybc:1:1")
	want := "Traceback (most recent call last):\n" +
		"  File \"main.py\", line 3, in main\n" +
		"    raise ValueError(\"bad thing\")\n" +
		"ValueError: bad thing\n"
	if got != want {
		t.Errorf("output = %q, want %q", got, want)
	}
}

func TestRunsResultOfWhatIsntThereIsAnError(t *testing.T) {
	tests := []struct {
		target  string
		wantErr string
	}{
		{"Rybc:7", "step 7 not found in run Rybc"},
		{"Rybc:7:1", "step 7 not found in run Rybc"},
		{"Rybc:1:5", "execution attempt 5 not found for step 1 in run Rybc"},
		{"Rnope", "failed to get run: not_found"},
	}
	for _, tt := range tests {
		engine := retriedRunEngine(t)
		run := runCLI(t, engine, "runs", "result", tt.target)
		if run.err == nil || run.err.Error() != tt.wantErr {
			t.Errorf("%s: err = %v, want %q", tt.target, run.err, tt.wantErr)
		}
	}
}

func TestRunsResultOfAnUnfinishedExecutionIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", runTopic(nil))
	run := runCLI(t, engine, "runs", "result", "R1")
	if run.err == nil || run.err.Error() != "no result yet" {
		t.Errorf("err = %v", run.err)
	}
}

// runTopic is a run topic with one step, whose one execution has the given
// result (nil while it hasn't one).
func runTopic(result map[string]any) map[string]any {
	var r any
	if result != nil {
		r = result
	}
	return map[string]any{"steps": map[string]any{
		"R1:1": map[string]any{
			"module": "m", "target": "w", "parentId": nil, "stepNumber": float64(1),
			"attempts":   map[string]any{"1": map[string]any{"executionId": "R1:1:1"}},
			"executions": map[string]any{"1": map[string]any{"executionId": "R1:1:1", "assignedAt": float64(1), "result": r}},
		},
	}}
}

func TestPrintResult(t *testing.T) {
	tests := []struct {
		name   string
		result map[string]any
		want   string
	}{
		{"a value", map[string]any{"type": "value", "value": map[string]any{"type": "raw", "data": []any{1.0, "a", nil, true}}}, "[1, \"a\", None, True]\n"},
		{"an error without frames", map[string]any{"type": "error", "error": map[string]any{"type": "KeyError", "message": "k"}}, "KeyError: k\n"},
		{"an error without a type", map[string]any{"type": "error", "error": map[string]any{"message": "lost"}}, "lost\n"},
		{"cancelled", map[string]any{"type": "cancelled"}, "Cancelled\n"},
		{"abandoned", map[string]any{"type": "abandoned"}, "Abandoned\n"},
		{"anything else", map[string]any{"type": "suspended"}, "suspended\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, _ := captureOutput(t, "", func() {
				if err := printResult(tt.result); err != nil {
					t.Error(err)
				}
			})
			if out != tt.want {
				t.Errorf("output = %q, want %q", out, tt.want)
			}
		})
	}
}

func TestRunsResultFetchesABlobBackedValue(t *testing.T) {
	blobValue := map[string]any{"type": "value", "value": map[string]any{"type": "blob", "key": "k1", "size": 4096.0, "references": []any{}}}

	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", runTopic(blobValue))
	engine.Blob("k1", []byte(`{"type": "set", "items": [1, 2]}`))
	if got := mustRunCLI(t, engine, "runs", "result", "R1"); got != "{1, 2}\n" {
		t.Errorf("output = %q", got)
	}

	// Without the blob, its size is still something to show.
	engine = capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", runTopic(blobValue))
	if got := mustRunCLI(t, engine, "runs", "result", "R1"); got != "<blob (4.0KiB)>\n" {
		t.Errorf("output = %q", got)
	}
}

func TestRunsInspectWithoutWaitingIsTheSnapshot(t *testing.T) {
	engine := retriedRunEngine(t)
	var got any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "runs", "inspect", "Rybc", "--no-wait")), &got); err != nil {
		t.Fatal(err)
	}
	if want := any(fixture(t, "run")); !reflect.DeepEqual(got, want) {
		t.Errorf("output differs from the topic")
	}
}

func TestRunsInspectWaitsForTheRootsResult(t *testing.T) {
	engine := capturedEngine(t)
	done := runTopic(map[string]any{"type": "value", "value": map[string]any{"type": "raw", "data": "x"}})
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", runTopic(nil), done)

	var got any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "runs", "inspect", "R1", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, any(done)) {
		t.Errorf("output = %v, want the finished run", got)
	}

	// Without a terminal, it waits without a word.
	engine = capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", runTopic(nil), done)
	if got := mustRunCLI(t, engine, "runs", "inspect", "R1"); got != "" {
		t.Errorf("output = %q", got)
	}
}

func TestRunsCancel(t *testing.T) {
	for _, output := range []string{"", "json"} {
		engine := capturedEngine(t)
		engine.Handle("POST", "/api/cancel_execution", enginetest.Response{Status: http.StatusNoContent})
		args := []string{"runs", "cancel", "Rybc:2:1"}
		want := "Execution cancelled.\n"
		if output != "" {
			args = append(args, "-o", output)
			want = "{\n  \"cancelled\": true\n}\n"
		}
		if got := mustRunCLI(t, engine, args...); got != want {
			t.Errorf("output = %q, want %q", got, want)
		}
		body := engine.Only("POST", "/api/cancel_execution").JSON(t)
		if want := map[string]any{"workspaceId": capturedWorkspace, "executionId": "Rybc:2:1"}; !reflect.DeepEqual(body, want) {
			t.Errorf("request = %v, want %v", body, want)
		}
	}
}

func TestRunsCancelReportsTheEnginesRefusal(t *testing.T) {
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/cancel_execution", http.StatusNotFound, fixture(t, "error_not_found"))
	run := runCLI(t, engine, "runs", "cancel", "Rybc:9:1")
	if run.err == nil || run.err.Error() != "failed to cancel execution: not_found" {
		t.Errorf("err = %v", run.err)
	}
}

func TestRunsRerunWithoutWaiting(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/rerun_step", fixture(t, "rerun_step"))
	if got := mustRunCLI(t, engine, "runs", "rerun", "Rybc:2", "--no-wait", "--catalog", "models/m@1"); got != "Step re-run (execution: Rybc:2:2, attempt: 2).\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/rerun_step").JSON(t)
	if want := map[string]any{"workspaceId": capturedWorkspace, "stepId": "Rybc:2", "catalog": "models/m@1"}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	engine = capturedEngine(t)
	engine.Reply("POST", "/api/rerun_step", fixture(t, "rerun_step"))
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "runs", "rerun", "Rybc:2", "--no-wait", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, fixture(t, "rerun_step")) {
		t.Errorf("output = %v", got)
	}
	if body := engine.Only("POST", "/api/rerun_step").JSON(t); body["catalog"] != nil {
		t.Errorf("catalog sent without one given: %v", body)
	}
}

func TestRunsRerunPrintsTheNewExecutionAndWaits(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/rerun_step", map[string]any{"executionId": "R1:1:2", "attempt": 2})
	done := runTopic(map[string]any{"type": "value", "value": map[string]any{"type": "raw", "data": "x"}})
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", runTopic(nil), done)

	if got := mustRunCLI(t, engine, "runs", "rerun", "R1:1"); got != "R1:1:2\n" {
		t.Errorf("output = %q, want the execution's id", got)
	}
}

func TestRunsRerunRefusesWhatIsntAStep(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "runs", "rerun", "Rybc")
	if run.err == nil || !strings.Contains(run.err.Error(), "invalid step ID format") {
		t.Errorf("err = %v", run.err)
	}
	if len(engine.Requests()) != 0 {
		t.Errorf("asked the engine anyway")
	}
}

func TestRunsCommandsNeedTheWorkspaceToExist(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "runs", "result", "Rybc", "-w", "elsewhere")
	if run.err == nil || run.err.Error() != "workspace not found: elsewhere" {
		t.Errorf("err = %v", run.err)
	}
}

func TestParseResultTarget(t *testing.T) {
	tests := []struct{ target, run, step, attempt string }{
		{"R", "R", "", ""},
		{"R:2", "R", "2", ""},
		{"R:2:3", "R", "2", "3"},
	}
	for _, tt := range tests {
		run, step, attempt := parseResultTarget(tt.target)
		if run != tt.run || step != tt.step || attempt != tt.attempt {
			t.Errorf("parseResultTarget(%q) = %q, %q, %q", tt.target, run, step, attempt)
		}
	}
}
