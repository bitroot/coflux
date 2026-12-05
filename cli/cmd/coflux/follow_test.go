package main

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"
)

var ansiPattern = regexp.MustCompile("\033\\[[0-9;]*[A-Za-z]|\r")

// plainText is terminal output as it reads, without escape codes.
func plainText(s string) string {
	return ansiPattern.ReplaceAllString(s, "")
}

func renderTree(t *testing.T, data map[string]any) string {
	t.Helper()
	return renderTreeWaiting(t, data, nil)
}

func renderTreeWaiting(t *testing.T, data map[string]any, queue map[string]any) string {
	t.Helper()
	out, _ := captureOutput(t, "", func() {
		renderStepTree(data, workersGates(queue), map[string]stepState{}, 0, 0)
	})
	return plainText(out)
}

func TestStepTreeShowsEachStepUnderItsParent(t *testing.T) {
	got := renderTree(t, fixture(t, "run_execution_1"))
	want := "● 1:1 test/main [Rybc]  ValueError: bad thing\n" +
		"├─ ● 2:1 test/item\n" +
		"└─ ● 4:1 test/producer\n"
	if got != want {
		t.Errorf("tree:\n%s\nwant:\n%s", got, want)
	}
}

// treeStep is a step of a run topic, with one execution of the given attempt.
func treeStep(module, target, parentID, attempt string, result map[string]any, children ...map[string]any) map[string]any {
	var r any
	if result != nil {
		r = result
	}
	var parent any
	if parentID != "" {
		parent = parentID
	}
	kids := make([]any, len(children))
	for i, c := range children {
		kids[i] = c
	}
	return map[string]any{
		"module": module, "target": target, "parentId": parent,
		"executions": map[string]any{attempt: map[string]any{
			"executionId": "", "assignedAt": float64(1), "result": r, "children": kids, "groups": map[string]any{},
		}},
	}
}

func TestStepTreeOrdersStepsByNumber(t *testing.T) {
	value := map[string]any{"type": "value"}
	steps := map[string]any{"R:1": treeStep("m", "root", "", "1", value)}
	for _, n := range []string{"2", "9", "10", "11"} {
		steps["R:"+n] = treeStep("m", "t"+n, "R:1:1", "1", value)
	}
	steps["R:1"].(map[string]any)["executions"].(map[string]any)["1"].(map[string]any)["executionId"] = "R:1:1"

	got := renderTree(t, map[string]any{"steps": steps})
	want := "● 1:1 m/root [R]\n" +
		"├─ ● 2:1 m/t2\n" +
		"├─ ● 9:1 m/t9\n" +
		"├─ ● 10:1 m/t10\n" +
		"└─ ● 11:1 m/t11\n"
	if got != want {
		t.Errorf("tree:\n%s\nwant:\n%s", got, want)
	}
}

func TestStepTreeShowsTheLatestAttempt(t *testing.T) {
	step := treeStep("m", "w", "", "9", map[string]any{"type": "error", "error": map[string]any{"message": "old"}})
	executions := step["executions"].(map[string]any)
	executions["10"] = map[string]any{"assignedAt": float64(2), "result": nil}

	got := renderTree(t, map[string]any{"steps": map[string]any{"R:1": step}})
	if want := "● 1:10 m/w [R]  Running...\n"; got != want {
		t.Errorf("tree = %q, want %q", got, want)
	}
}

func TestStepTreeSaysWhyNoWorkerHasTakenAStep(t *testing.T) {
	root := treeStep("m", "root", "", "1", nil)
	root["executions"].(map[string]any)["1"].(map[string]any)["executionId"] = "R:1:1"
	pending := func(target string) map[string]any {
		step := treeStep("m", target, "R:1:1", "1", nil)
		delete(step["executions"].(map[string]any)["1"].(map[string]any), "assignedAt")
		return step
	}
	gate := func(fields map[string]any) map[string]any {
		fields["type"] = "workers"
		return map[string]any{"dependencies": []any{fields}}
	}
	data := map[string]any{"steps": map[string]any{
		"R:1": root, "R:2": pending("a"), "R:3": pending("b"), "R:4": pending("c"), "R:5": pending("d"),
	}}
	queue := map[string]any{
		// Its own gate is of a step that's since been taken.
		"R:1:1": gate(map[string]any{"reason": "none"}),
		"R:2:1": gate(map[string]any{"reason": "starting", "pools": []any{"app"}}),
		"R:3:1": gate(map[string]any{"reason": "failing", "pools": []any{"batch"}, "error": "launch_process_failed", "retryAt": float64(time.Now().Add(3 * time.Second).UnixMilli())}),
		// Waiting on something else, which the tree leaves to the queue.
		"R:4:1": map[string]any{"dependencies": []any{map[string]any{"type": "execution", "executionId": "R:2:1"}}},
	}

	got := renderTreeWaiting(t, data, queue)
	want := "● 1:1 m/root [R]  Running...\n" +
		"├─ ● 2:1 m/a  Waiting on a worker starting (pool app)\n" +
		"├─ ● 3:1 m/b  No worker: pool batch failing: launch_process_failed, retrying in 3s\n" +
		"├─ ● 4:1 m/c\n" +
		"└─ ● 5:1 m/d\n"
	if got != want {
		t.Errorf("tree:\n%s\nwant:\n%s", got, want)
	}
}

func TestComputeExecutionStatus(t *testing.T) {
	tests := []struct {
		name       string
		exec       map[string]any
		wantStatus string
		wantDetail string
	}{
		{"waiting", map[string]any{"createdAt": 5.0}, "pending", ""},
		{"assigned", map[string]any{"assignedAt": 6.0}, "running", ""},
		{"a value", map[string]any{"result": map[string]any{"type": "value"}}, "completed", ""},
		{"an error", map[string]any{"result": map[string]any{"type": "error", "error": map[string]any{"type": "E", "message": "m"}}}, "error", "E: m"},
		{"spawned and done", map[string]any{"result": map[string]any{"type": "spawned", "result": map[string]any{"type": "cached"}}}, "cached", ""},
		{"spawned and going", map[string]any{"assignedAt": 1.0, "result": map[string]any{"type": "spawned"}}, "running", ""},
		{"cancelled", map[string]any{"result": map[string]any{"type": "cancelled"}}, "cancelled", ""},
		{"something new", map[string]any{"result": map[string]any{"type": "novel"}}, "novel", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, detail, _ := computeExecutionStatus(tt.exec)
			if status != tt.wantStatus || detail != tt.wantDetail {
				t.Errorf("got %q, %q, want %q, %q", status, detail, tt.wantStatus, tt.wantDetail)
			}
		})
	}
}

func TestARunIsCompleteByItsLatestAttempts(t *testing.T) {
	withAttempts := func(parent any, results map[string]any) map[string]any {
		executions := map[string]any{}
		for attempt, result := range results {
			executions[attempt] = map[string]any{"result": result}
		}
		return map[string]any{"parentId": parent, "executions": executions}
	}
	failed := map[string]any{"type": "error"}
	succeeded := map[string]any{"type": "value"}

	tests := []struct {
		name     string
		steps    map[string]any
		wantRoot [2]any
		wantAll  [2]any
	}{
		{"nothing yet", map[string]any{}, [2]any{0, false}, [2]any{0, false}},
		{
			// Attempt 10 succeeded after attempt 9 failed.
			"retried until it succeeded",
			map[string]any{"R:1": withAttempts(nil, map[string]any{"9": failed, "10": succeeded})},
			[2]any{0, true}, [2]any{0, true},
		},
		{
			"retried and still going",
			map[string]any{"R:1": withAttempts(nil, map[string]any{"9": failed, "10": nil})},
			[2]any{0, false}, [2]any{0, false},
		},
		{
			"a child failed",
			map[string]any{
				"R:1": withAttempts(nil, map[string]any{"1": succeeded}),
				"R:2": withAttempts("R:1:1", map[string]any{"1": failed}),
			},
			[2]any{0, true}, [2]any{1, true},
		},
		{
			"the root failed",
			map[string]any{"R:1": withAttempts(nil, map[string]any{"1": failed})},
			[2]any{1, true}, [2]any{1, true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := map[string]any{"steps": tt.steps}
			if code, done := checkRootComplete(data); code != tt.wantRoot[0] || done != tt.wantRoot[1] {
				t.Errorf("checkRootComplete() = %v, %v, want %v", code, done, tt.wantRoot)
			}
			if code, done := checkAllComplete(data); code != tt.wantAll[0] || done != tt.wantAll[1] {
				t.Errorf("checkAllComplete() = %v, %v, want %v", code, done, tt.wantAll)
			}
		})
	}
}

func TestGroupSummaryCountsWhatIsUnsettledInEachBranch(t *testing.T) {
	states := map[string]stepState{
		"R:2": {Status: "completed"},
		"R:3": {Status: "error"},
		"R:4": {Status: "completed"},
		"R:5": {Status: "running"},
	}
	// R:4 completed, but something under it is still running.
	children := map[string][]string{"R:4": {"R:5"}}
	got := plainText(buildGroupSummary("batch", []string{"R:2", "R:3", "R:4"}, states, children))
	if want := "batch 1 of 3 (1 running, 1 error)"; got != want {
		t.Errorf("summary = %q, want %q", got, want)
	}
}

func TestStatusAnnotation(t *testing.T) {
	tests := []struct{ status, detail, want string }{
		{"completed", "", ""},
		{"pending", "", ""},
		{"cached", "", "  (cached)"},
		{"error", "E: m", "  E: m"},
		{"error", "", "  error"},
		{"spawned", "R2", " → R2  (spawned)"},
		{"suspended", "", "  suspended"},
	}
	for _, tt := range tests {
		if got := plainText(statusAnnotation(tt.status, tt.detail)); got != tt.want {
			t.Errorf("statusAnnotation(%q, %q) = %q, want %q", tt.status, tt.detail, got, tt.want)
		}
	}
}

func TestWatchingARunShowsWhatTheQueueSaysOfIt(t *testing.T) {
	engine := capturedEngine(t)
	pending := runTopic(nil)
	delete(pending["steps"].(map[string]any)["R1:1"].(map[string]any)["executions"].(map[string]any)["1"].(map[string]any), "assignedAt")
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", pending)
	engine.Topic("workspaces/"+capturedWorkspace+"/queue", map[string]any{
		"R1:1:1": map[string]any{"dependencies": []any{map[string]any{"type": "workers", "reason": "disabled", "pools": []any{"batch"}}}},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()
	out, _ := captureOutput(t, "", func() {
		_, _ = watchRun(ctx, engine.Host(), false, "", "R1", capturedWorkspace)
	})
	if !strings.HasSuffix(plainText(out), "● 1:1 m/w [R1]  No worker: pool batch disabled\n") {
		t.Errorf("output = %q", plainText(out))
	}
}

func TestWatchingARunEndsWhenEveryStepHas(t *testing.T) {
	engine := capturedEngine(t)
	done := runTopic(map[string]any{"type": "value", "value": map[string]any{"type": "raw", "data": "x"}})
	engine.Topic("workspaces/"+capturedWorkspace+"/runs/R1", runTopic(nil), done)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var code int
	var err error
	out, _ := captureOutput(t, "", func() {
		code, err = watchRun(ctx, engine.Host(), false, "", "R1", capturedWorkspace)
	})
	if err != nil || code != 0 {
		t.Fatalf("watchRun() = %v, %v", code, err)
	}
	if !strings.HasSuffix(plainText(out), "● 1:1 m/w [R1]\n") {
		t.Errorf("output = %q", plainText(out))
	}
}

func TestWaitingForARunThatIsntThereIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := waitForRootResult(ctx, engine.Host(), false, "", "Rnope", capturedWorkspace); err == nil || !strings.Contains(err.Error(), "not_found") {
		t.Errorf("err = %v", err)
	}
}
