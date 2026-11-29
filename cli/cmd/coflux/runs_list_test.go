package main

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestListRuns(t *testing.T) {
	data := map[string]any{
		"Ra": map[string]any{"module": "m", "target": "one", "createdAt": float64(1), "outcome": "completed", "active": nil},
		// Something of it is unfinished, which is how it stands, whatever its
		// first step came to.
		"Rb": map[string]any{"module": "m", "target": "two", "createdAt": float64(3), "outcome": "errored", "active": "running"},
		"Rc": map[string]any{
			"module": "other", "target": "one", "createdAt": float64(2), "outcome": "errored", "active": nil,
			"createdBy": map[string]any{"type": "user", "externalId": "u1"},
		},
	}
	ids := func(entries []runEntry) []string {
		var ids []string
		for _, e := range entries {
			ids = append(ids, e.id)
		}
		return ids
	}
	tests := []struct {
		name   string
		module string
		status string
		want   []string
	}{
		{"newest first", "", "", []string{"Rb", "Rc", "Ra"}},
		{"by module", "m", "", []string{"Rb", "Ra"}},
		{"by status", "", "errored", []string{"Rc"}},
		{"by what's unfinished", "", "running", []string{"Rb"}},
		{"by both", "other", "completed", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ids(listRuns(data, tt.module, tt.status)); !slices.Equal(got, tt.want) {
				t.Errorf("listRuns() = %v, want %v", got, tt.want)
			}
		})
	}
	if by := listRuns(data, "other", "")[0].createdBy; by != "user u1" {
		t.Errorf("createdBy = %q, want %q", by, "user u1")
	}
}

func TestRunsListShowsRecentRuns(t *testing.T) {
	engine := capturedEngine(t)
	runs := fixture(t, "runs")
	runs["Rnew"] = map[string]any{"id": "Rnew", "module": "test", "target": "asks", "createdAt": 1795984800000.0, "active": "running", "outcome": nil,
		"createdBy": map[string]any{"type": "token", "externalId": "t1"}}
	engine.Topic("workspaces/"+capturedWorkspace+"/runs", runs)

	got := lines(mustRunCLI(t, engine, "runs", "list"))
	want := []string{
		"ID    Workflow   Status     Started                  Started by",
		"Rnew  test/asks  running    2026-11-29 20:40:00 UTC  token t1",
		"Rybc  test/main  completed  2026-11-29 20:38:32 UTC  -",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output = %q, want %q", got, want)
	}

	var listed []map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "runs", "list", "--status", "completed", "-o", "json")), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0]["id"] != "Rybc" {
		t.Errorf("output = %v", listed)
	}

	if got := mustRunCLI(t, engine, "runs", "list", "--module", "other"); got != "No matching runs.\n" {
		t.Errorf("output = %q", got)
	}
	if run := runCLI(t, engine, "runs", "list", "--status", "done"); run.err == nil || !strings.HasPrefix(run.err.Error(), `invalid status "done"`) {
		t.Errorf("err = %v", run.err)
	}

	engine = capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/runs", map[string]any{})
	if got := mustRunCLI(t, engine, "runs", "list"); got != "No runs.\n" {
		t.Errorf("output = %q", got)
	}
}
