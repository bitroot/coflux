package main

import (
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

// workspacesEngine is a fake engine with a few workspaces, one archived
// under the name of a live one.
func workspacesEngine(t *testing.T) *enginetest.Engine {
	engine := enginetest.New(t)
	engine.Topic("workspaces", map[string]any{
		"W1": map[string]any{"name": "production", "baseId": nil, "state": "active"},
		"W2": map[string]any{"name": "staging", "baseId": "W1", "state": "paused"},
		"W3": map[string]any{"name": "dev/joe", "baseId": "W2", "state": "active"},
		"W0": map[string]any{"name": "staging", "baseId": nil, "state": "archived"},
	})
	for _, endpoint := range []string{"create_workspace", "update_workspace", "archive_workspace", "pause_workspace", "resume_workspace"} {
		engine.Handle("POST", "/api/"+endpoint, enginetest.Response{Status: http.StatusOK, Body: map[string]any{"id": "W9"}})
	}
	return engine
}

func TestWorkspacesListShowsEachWithItsBase(t *testing.T) {
	engine := workspacesEngine(t)
	got := lines(mustRunCLI(t, engine, "workspaces", "list"))
	want := []string{
		"Name        Base",
		"dev/joe     staging",
		"production  (None)",
		"staging     production",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output = %q, want %q", got, want)
	}

	engine = enginetest.New(t)
	engine.Topic("workspaces", map[string]any{})
	if got := mustRunCLI(t, engine, "workspaces", "list"); got != "No workspaces found.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestWorkspacesCreate(t *testing.T) {
	engine := workspacesEngine(t)
	if got := mustRunCLI(t, engine, "workspaces", "create", "dev/ann", "--base", "staging"); got != "Created workspace 'dev/ann'.\n" {
		t.Errorf("output = %q", got)
	}
	// The base is the live workspace of that name, not the archived one.
	body := engine.Only("POST", "/api/create_workspace").JSON(t)
	if want := map[string]any{"name": "dev/ann", "baseId": "W2"}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	engine = workspacesEngine(t)
	mustRunCLI(t, engine, "workspaces", "create", "top")
	if body := engine.Only("POST", "/api/create_workspace").JSON(t); !reflect.DeepEqual(body, map[string]any{"name": "top"}) {
		t.Errorf("request = %v", body)
	}

	engine = workspacesEngine(t)
	if run := runCLI(t, engine, "workspaces", "create", "x", "--base", "nope"); run.err == nil || run.err.Error() != "base workspace not found: nope" {
		t.Errorf("err = %v", run.err)
	}
	if len(engine.Received("POST", "/api/create_workspace")) != 0 {
		t.Errorf("created it anyway")
	}
}

func TestWorkspacesCreateReportsTheEnginesRefusal(t *testing.T) {
	engine := workspacesEngine(t)
	engine.Fail("POST", "/api/create_workspace", http.StatusConflict, map[string]any{"error": "conflict", "details": map[string]any{"name": "taken"}})
	if run := runCLI(t, engine, "workspaces", "create", "staging"); run.err == nil || run.err.Error() != "conflict\n  name: taken" {
		t.Errorf("err = %v", run.err)
	}
}

func TestWorkspacesUpdate(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantBody map[string]any
		wantOut  string
	}{
		{"rename", []string{"--name", "dev/joseph"}, map[string]any{"workspaceId": "W3", "name": "dev/joseph"}, "Updated workspace 'dev/joseph'.\n"},
		{"rebase", []string{"--base", "production"}, map[string]any{"workspaceId": "W3", "baseId": "W1"}, "Updated workspace 'dev/joe'.\n"},
		{"no base", []string{"--no-base"}, map[string]any{"workspaceId": "W3", "baseId": nil}, "Updated workspace 'dev/joe'.\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := workspacesEngine(t)
			if got := mustRunCLI(t, engine, append([]string{"workspaces", "update", "-w", "dev/joe"}, tt.args...)...); got != tt.wantOut {
				t.Errorf("output = %q", got)
			}
			if body := engine.Only("POST", "/api/update_workspace").JSON(t); !reflect.DeepEqual(body, tt.wantBody) {
				t.Errorf("request = %v, want %v", body, tt.wantBody)
			}
		})
	}

	engine := workspacesEngine(t)
	if run := runCLI(t, engine, "workspaces", "update", "-w", "dev/joe", "--base", "nope"); run.err == nil || run.err.Error() != "base workspace not found: nope" {
		t.Errorf("err = %v", run.err)
	}
}

func TestWorkspacesArchivePauseAndResume(t *testing.T) {
	tests := []struct {
		command string
		wantOut string
	}{
		{"archive", "Archived workspace 'staging'.\n"},
		{"pause", "Paused workspace 'staging'.\n"},
		{"resume", "Resumed workspace 'staging'.\n"},
	}
	for _, tt := range tests {
		t.Run(tt.command, func(t *testing.T) {
			engine := workspacesEngine(t)
			if got := mustRunCLI(t, engine, "workspaces", tt.command, "-w", "staging"); got != tt.wantOut {
				t.Errorf("output = %q", got)
			}
			body := engine.Only("POST", "/api/"+tt.command+"_workspace").JSON(t)
			if want := map[string]any{"workspaceId": "W2"}; !reflect.DeepEqual(body, want) {
				t.Errorf("request = %v, want %v", body, want)
			}

			engine = workspacesEngine(t)
			if run := runCLI(t, engine, "workspaces", tt.command, "-w", "nope"); run.err == nil || run.err.Error() != "workspace not found: nope" {
				t.Errorf("err = %v", run.err)
			}
		})
	}
}

// A workspace named as an argument isn't the one a command would act on, so
// the command is refused rather than run on the configured one.
func TestWorkspaceNamedAsAnArgumentIsRefused(t *testing.T) {
	for _, command := range []string{"archive", "pause", "resume", "update"} {
		t.Run(command, func(t *testing.T) {
			engine := workspacesEngine(t)
			run := runCLI(t, engine, "workspaces", command, "-w", "staging", "dev/joe")
			want := `unexpected argument "dev/joe": 'coflux workspaces ` + command + `' acts on the workspace given with --workspace (-w)`
			if run.err == nil || run.err.Error() != want {
				t.Errorf("err = %v", run.err)
			}
			if requests := engine.Requests(); len(requests) != 0 {
				t.Errorf("requests = %v", requests)
			}
		})
	}
}

func TestCommandsThatTakeNoArgumentsRefuseThem(t *testing.T) {
	engine := workspacesEngine(t)
	for _, args := range [][]string{{"workspaces", "list"}, {"pools", "list"}, {"queue"}, {"tokens", "create"}, {"logout"}} {
		run := runCLI(t, engine, append(args, "extra")...)
		want := `unexpected argument "extra": 'coflux ` + strings.Join(args, " ") + `' takes none`
		if run.err == nil || run.err.Error() != want {
			t.Errorf("%v: err = %v", args, run.err)
		}
	}
	if requests := engine.Requests(); len(requests) != 0 {
		t.Errorf("requests = %v", requests)
	}
}
