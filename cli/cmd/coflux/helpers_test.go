package main

import (
	"context"
	"net/http"
	"slices"
	"testing"

	"github.com/bitroot/coflux/cli/internal/api"
	"github.com/bitroot/coflux/cli/internal/auth"
	"github.com/bitroot/coflux/cli/internal/enginetest"
)

func TestCompareIDsOrdersNumbersAsNumbers(t *testing.T) {
	ids := []string{"R:10", "R:2", "R:1:10", "R:1:9", "Q:3", "R:1", "R:x"}
	slices.SortFunc(ids, compareIDs)
	if want := []string{"Q:3", "R:1", "R:1:9", "R:1:10", "R:2", "R:10", "R:x"}; !slices.Equal(ids, want) {
		t.Errorf("sorted = %v, want %v", ids, want)
	}
}

func TestPrintTableAlignsColumnsByWhatShows(t *testing.T) {
	out, _ := captureOutput(t, "", func() {
		printTable([]string{"Value", "N"}, [][]string{{`{"a" ↦ 1}`, "1"}, {"plain", "22"}})
		printTable([]string{"Nothing"}, nil)
	})
	want := []string{"Value      N", `{"a" ↦ 1}  1`, "plain      22"}
	if got := lines(out); !slices.Equal(got, want) {
		t.Errorf("output = %q, want %q", got, want)
	}
}

func TestHumanSize(t *testing.T) {
	tests := map[int64]string{
		0: "0 bytes", 1023: "1023 bytes", 1024: "1.0KiB", 1536: "1.5KiB",
		5 << 20: "5.0MiB", 3 << 30: "3.0GiB", 2 << 40: "2.0TiB",
	}
	for size, want := range tests {
		if got := humanSize(size); got != want {
			t.Errorf("humanSize(%d) = %q, want %q", size, got, want)
		}
	}
}

func TestFormatTimestamp(t *testing.T) {
	if got := formatTimestamp(0); got != "" {
		t.Errorf("formatTimestamp(0) = %q", got)
	}
	if got := formatTimestamp(1795984715); got != "2026-11-29 20:38:35 UTC" {
		t.Errorf("formatTimestamp() = %q", got)
	}
}

func TestSplitTargetTakesTheLastSlash(t *testing.T) {
	tests := []struct{ in, module, name string }{
		{"app.flows/train", "app.flows", "train"},
		{"a/b/c", "a/b", "c"},
		{"train", "", "train"},
	}
	for _, tt := range tests {
		if module, name := splitTarget(tt.in); module != tt.module || name != tt.name {
			t.Errorf("splitTarget(%q) = %q, %q", tt.in, module, name)
		}
	}
}

func TestResolveWorkspaceIDSkipsArchivedWorkspaces(t *testing.T) {
	engine := enginetest.New(t)
	engine.Topic("workspaces", map[string]any{
		"Wold": map[string]any{"name": "dev", "state": "archived"},
		"Wnew": map[string]any{"name": "dev", "state": "active"},
	})
	client := api.NewClient(engine.Host(), false, "")
	for i := 0; i < 10; i++ {
		if id, err := resolveWorkspaceID(context.Background(), client, "dev"); err != nil || id != "Wnew" {
			t.Fatalf("resolveWorkspaceID() = %q, %v", id, err)
		}
	}
	if _, err := resolveWorkspaceID(context.Background(), client, "nope"); err == nil || err.Error() != "workspace not found: nope" {
		t.Errorf("err = %v", err)
	}

	engine = enginetest.New(t)
	engine.Fail("GET", "/topics/workspaces", http.StatusInternalServerError, map[string]any{"error": "internal"})
	client = api.NewClient(engine.Host(), false, "")
	if _, err := resolveWorkspaceID(context.Background(), client, "dev"); err == nil || err.Error() != "failed to get workspaces: internal" {
		t.Errorf("err = %v", err)
	}
}

func TestStudioName(t *testing.T) {
	if got := studioName(auth.DefaultStudioURL); got != "Studio" {
		t.Errorf("studioName() = %q", got)
	}
	if got := studioName("http://localhost:7000"); got != "Studio at http://localhost:7000" {
		t.Errorf("studioName() = %q", got)
	}
}

func TestCommandsSayWhenThereIsNoWorkspace(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "runs", "result", "R1", "--workspace", "")
	if run.err == nil || run.err.Error() != "workspace is required (use --workspace, COFLUX_WORKSPACE, or set in config)" {
		t.Errorf("err = %v", run.err)
	}
}
