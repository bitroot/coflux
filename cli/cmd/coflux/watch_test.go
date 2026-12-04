package main

import (
	"strings"
	"testing"
	"time"
)

// watching runs a command that watches until it's stopped, for long enough
// to see what it draws.
var watching = cliOptions{timeout: 300 * time.Millisecond}

func TestWatchingRedrawsAsTopicsChange(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/manifests", map[string]any{}, fixture(t, "manifests"))

	run := runCLIWith(t, engine, cliOptions{timeout: time.Second}, "manifests", "inspect", "--watch")
	if run.err != nil {
		t.Fatal(run.err)
	}
	// Drawn once, then moved up over and drawn again.
	if !strings.Contains(run.stdout, "No modules registered.") || !strings.Contains(run.stdout, "\033[1A") {
		t.Errorf("output = %q", run.stdout)
	}
	if got := lines(plainText(run.stdout)); got[len(got)-1] != "  main  (x, y)" {
		t.Errorf("last line = %q", got[len(got)-1])
	}
}

func TestWatchingSessionsAndLaunches(t *testing.T) {
	engine := launchesEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/sessions", fixture(t, "sessions"))

	run := runCLIWith(t, engine, watching, "sessions", "list", "--watch")
	if run.err != nil || !strings.Contains(plainText(run.stdout), "● DXYwVryslzJ5  (none)") {
		t.Errorf("run = %+v", run)
	}
	run = runCLIWith(t, engine, watching, "pools", "launches", "gpu", "--watch")
	if run.err != nil || !strings.Contains(plainText(run.stdout), "Wrun  v3  ◆ Running") {
		t.Errorf("run = %+v", run)
	}
}

func TestWatchingATopicThatIsntThereIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLIWith(t, engine, cliOptions{timeout: 5 * time.Second}, "manifests", "inspect", "--watch")
	if run.err == nil || run.err.Error() != "subscription error: not_found" {
		t.Errorf("err = %v", run.err)
	}
}
