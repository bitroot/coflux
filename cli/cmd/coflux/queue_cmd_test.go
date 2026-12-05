package main

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/tags"
)

// queueEntry is an entry of the queue topic, as the engine gives it.
func queueTopicEntry(module, target string, assignedAt, executeAfter any, dependencies ...any) map[string]any {
	if dependencies == nil {
		dependencies = []any{}
	}
	return map[string]any{
		"module": module, "target": target, "assignedAt": assignedAt, "executeAfter": executeAfter,
		"dependencies": dependencies, "requires": map[string]any{},
	}
}

func TestQueueSaysWhyEachExecutionIsWaiting(t *testing.T) {
	engine := capturedEngine(t)
	queue := fixture(t, "queue")
	later := float64(time.Now().Add(time.Hour).UnixMilli())
	queue["Rq:1:1"] = queueTopicEntry("test", "main", nil, nil)
	queue["Rq:2:1"] = queueTopicEntry("test", "item", nil, later)
	queue["Rq:10:1"] = queueTopicEntry("test", "item", nil, nil, map[string]any{"type": "execution", "executionId": "Rq:2:1"})
	queue["Rq:11:1"] = queueTopicEntry("other", "thing", nil, nil)
	// An engine that says why no worker has taken what's ready.
	workers := func(reason string, more map[string]any) map[string]any {
		gate := map[string]any{"type": "workers", "reason": reason, "pools": []any{"gpu"}}
		for key, value := range more {
			gate[key] = value
		}
		return gate
	}
	soon := float64(time.Now().Add(90 * time.Second).UnixMilli())
	queue["Rq:12:1"] = queueTopicEntry("other", "thing", nil, nil, workers("none", map[string]any{"pools": []any{}}))
	queue["Rq:13:1"] = queueTopicEntry("test", "item", nil, nil, workers("failing", map[string]any{"error": "exit_code:1", "retryAt": soon}))
	queue["Rq:14:1"] = queueTopicEntry("test", "item", nil, nil, workers("starting", nil))
	queue["Rq:15:1"] = queueTopicEntry("test", "item", nil, nil, workers("disabled", map[string]any{"pools": []any{"gpu", "cpu"}}))
	queue["Rq:16:1"] = queueTopicEntry("test", "item", nil, nil, workers("full", nil))
	queue["Rq:17:1"] = queueTopicEntry("test", "item", nil, nil, workers("undeclared", map[string]any{"retryAt": soon}))
	engine.Topic("workspaces/"+capturedWorkspace+"/queue", queue)
	// The captured worker hosts test's targets, has run five executions,
	// and is running none.
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", fixture(t, "sessions"))

	got := lines(plainText(mustRunCLI(t, engine, "queue", "--no-watch")))
	want := []string{
		"Execution   Target         Requires  Waiting on                                           Status",
		"● R45Q:1:1  main (test)                                                                   assigned",
		"● Rq:1:1    main (test)                                                                   unknown",
		"● Rq:2:1    item (test)                                                                   scheduled",
		"● Rq:10:1   item (test)              Rq:2:1                                               waiting",
		"● Rq:11:1   thing (other)                                                                 no session",
		"● Rq:12:1   thing (other)            no pool or worker hosts it                           no worker",
		"● Rq:13:1   item (test)              pool gpu failing: exit_code:1, retrying in 1m30s     no worker",
		"● Rq:14:1   item (test)              a worker starting (pool gpu)                         waiting",
		"● Rq:15:1   item (test)              pools gpu, cpu disabled                              no worker",
		"● Rq:16:1   item (test)              pool gpu at its worker limit                         waiting",
		"● Rq:17:1   item (test)              workers of pool gpu don't run it, retrying in 1m30s  no worker",
		"● Rybc:2:2  item (test)                                                                   assigned",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestQueueSaysWhenItIsEmpty(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/queue", map[string]any{})
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", map[string]any{})
	if got := mustRunCLI(t, engine, "queue", "--no-watch"); got != "Queue is empty.\n" {
		t.Errorf("output = %q", got)
	}
}

// Output that isn't a terminal (here, captured) gets a snapshot, as a script
// would want, rather than a watch that never ends.
func TestQueueOutsideATerminalIsShownOnce(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/queue", map[string]any{})
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", map[string]any{})
	done := make(chan string, 1)
	go func() { done <- mustRunCLI(t, engine, "queue") }()
	select {
	case got := <-done:
		if got != "Queue is empty.\n" {
			t.Errorf("output = %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("still watching")
	}
}

func TestQueueAsJSONIsTheTopic(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/queue", fixture(t, "queue"))
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "queue", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, fixture(t, "queue")) {
		t.Errorf("output = %v", got)
	}
}

func TestQueueStatus(t *testing.T) {
	session := sessionEntry{
		connected: true, concurrency: 2, executions: 1,
		targetMap: map[string][]string{"m": {"t"}},
		provides:  tags.Set{"gpu": {List: []string{"A100"}}},
	}
	tests := []struct {
		name      string
		entry     queueEntry
		sessions  []sessionEntry
		workspace string
		want      queueStatus
	}{
		{"assigned", queueEntry{assignedAt: 1}, nil, "", queueStatusAssigned},
		{"held back by a dependency, though paused", queueEntry{dependencies: []string{"x"}}, nil, "paused", queueStatusDependencies},
		{"paused", queueEntry{}, nil, "paused", queueStatusPaused},
		{"a session that can take it", queueEntry{module: "m", target: "t", requires: tags.Set{"gpu": {List: []string{"H100", "A100"}}}}, []sessionEntry{session}, "", queueStatusUnknown},
		{"a session with any value of what it requires", queueEntry{module: "m", target: "t", requires: tags.Set{"gpu": {Any: true}}}, []sessionEntry{session}, "", queueStatusUnknown},
		{"no session with the target", queueEntry{module: "m", target: "other"}, []sessionEntry{session}, "", queueStatusNoSession},
		{"no session providing what it requires", queueEntry{module: "m", target: "t", requires: tags.Set{"gpu": {List: []string{"H100"}}}}, []sessionEntry{session}, "", queueStatusNoSession},
		{"no session providing any value of what it requires", queueEntry{module: "m", target: "t", requires: tags.Set{"region": {Any: true}}}, []sessionEntry{session}, "", queueStatusNoSession},
		{"the session is full", queueEntry{module: "m", target: "t"}, []sessionEntry{{connected: true, concurrency: 1, executions: 1, targetMap: session.targetMap}}, "", queueStatusNoSession},
		{"the session is draining", queueEntry{module: "m", target: "t"}, []sessionEntry{{connected: true, workerState: "draining", targetMap: session.targetMap}}, "", queueStatusNoSession},
		{"the session is gone", queueEntry{module: "m", target: "t"}, []sessionEntry{{targetMap: session.targetMap}}, "", queueStatusNoSession},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := getQueueEntryStatus(tt.entry, tt.sessions, tt.workspace); got != tt.want {
				t.Errorf("status = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseQueueDependency(t *testing.T) {
	tests := []struct {
		raw  any
		want string
	}{
		{"R:1:1", "R:1:1"},
		{map[string]any{"type": "execution", "executionId": "R:2:1"}, "R:2:1"},
		{map[string]any{"type": "input", "inputId": "R/i1"}, "input R/i1"},
		{map[string]any{"type": "stream", "stepId": "R:2", "index": 0.0, "sequence": 5.0}, "stream R:2:0@5"},
		{map[string]any{"type": "stream", "sequence": 5.0}, "stream @5"},
		{map[string]any{"type": "catalog", "path": "models/m", "number": 3.0}, "catalog models/m@3+"},
		{map[string]any{"type": "concurrency", "limit": 2.0, "holders": []any{"R:3:1", "R:4:1"}}, "concurrency limit 2 (held by R:3:1, R:4:1)"},
		{map[string]any{"type": "concurrency", "limit": 1.0}, "concurrency limit 1"},
		{map[string]any{"type": "novel"}, "novel"},
	}
	for _, tt := range tests {
		got, ok := parseQueueDependency(tt.raw)
		if !ok || got != tt.want {
			t.Errorf("parseQueueDependency(%v) = %q, %v, want %q", tt.raw, got, ok, tt.want)
		}
	}
	if _, ok := parseQueueDependency(map[string]any{}); ok {
		t.Error("a dependency of no kind counted")
	}
}

func TestWatchingTheQueueShowsWhetherTheWorkspaceIsPaused(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/queue", map[string]any{"Rq:1:1": queueTopicEntry("test", "main", nil, nil)})
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", fixture(t, "sessions"))
	engine.Topic("workspaces", map[string]any{capturedWorkspace: map[string]any{"name": "default", "state": "paused"}})

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	out, _ := captureOutput(t, "", func() {
		if err := watchQueue(ctx, engine.Host(), false, "", capturedWorkspace); err != nil {
			t.Error(err)
		}
	})
	// Redrawn as each topic arrives, the last time with them all.
	got := lines(plainText(out))
	if last := got[len(got)-1]; !strings.HasPrefix(last, "● Rq:1:1") || !strings.HasSuffix(last, "paused") {
		t.Errorf("output = %q", got)
	}
}
