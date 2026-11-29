package main

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestSessionsListShowsWhatEachIsRunning(t *testing.T) {
	engine := capturedEngine(t)
	topic := fixture(t, "sessions")
	topic["Zgone"] = map[string]any{
		"connected": false, "concurrency": 2.0, "executing": 0.0, "executions": 0.0, "poolName": "gpu",
		"createdBy": map[string]any{"type": "user", "externalId": "u1"},
		"provides":  map[string]any{"gpu": []any{"A100", "H100"}}, "targets": map[string]any{},
	}
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", topic)

	got := lines(plainText(mustRunCLI(t, engine, "sessions", "list")))
	// The captured worker has been given five executions, and is running
	// none of them.
	want := []string{
		"Session         Pool    Started by  Targets  Provides       Load",
		"● DXYwVryslzJ5  (none)  -           4                       0/4",
		"● Zgone         gpu     user u1     0        gpu=A100,H100  0/2",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestSessionsListAsJSONIsTheTopic(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", fixture(t, "sessions"))
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "sessions", "list", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, fixture(t, "sessions")) {
		t.Errorf("output = %v", got)
	}
}

func TestSessionsListSaysWhenThereAreNone(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", map[string]any{})
	if got := mustRunCLI(t, engine, "sessions", "list"); got != "No active sessions.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestSessionLoadIsWhatItsRunningNow(t *testing.T) {
	entries := parseSessionEntries(map[string]any{
		"S1": map[string]any{"executing": 1.0, "executions": 7.0, "concurrency": 2.0},
		// From an engine that counted what was running as "executions".
		"S2": map[string]any{"executions": 1.0, "concurrency": 2.0},
	})
	if entries[0].executions != 1 || entries[1].executions != 1 {
		t.Errorf("load = %d, %d, want 1, 1", entries[0].executions, entries[1].executions)
	}
}

func TestStripAnsiLeavesTheText(t *testing.T) {
	if got := stripAnsi(colorGreen + "●" + colorReset + " a" + colorDim + "b" + colorReset); got != "● ab" {
		t.Errorf("stripAnsi() = %q", got)
	}
	if got := visibleWidth(colorRed + "✗ Failed" + colorReset); got != 8 {
		t.Errorf("visibleWidth() = %d", got)
	}
}

func TestFormatTableAlignsWhatShows(t *testing.T) {
	got := formatTable([]string{"A", "B"}, [][]string{{colorGreen + "●" + colorReset + " x", "1"}, {"long one", "2"}})
	want := []string{"A         B  ", colorGreen + "●" + colorReset + " x       1  ", "long one  2  "}
	if !slices.Equal(got, want) {
		t.Errorf("formatTable() = %q, want %q", got, want)
	}
}
