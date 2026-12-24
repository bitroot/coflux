package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
	"github.com/bitroot/coflux/cli/internal/tags"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

// Starting, the worker finds its workspace by name, opens a session in it,
// connects with that session and declares what it can run.
func TestWorkerConnectsWithASessionInItsWorkspace(t *testing.T) {
	h := newHarness(t)
	h.cfg.Worker.Provides = []string{"gpu:A100", "fast"}
	h.cfg.Worker.Accepts = []string{"region:eu"}
	h.start()

	sessions := h.engine.Requests("/api/create_session")
	if len(sessions) != 1 {
		t.Fatalf("expected one session to be created, got %d", len(sessions))
	}
	var body map[string]any
	_ = json.Unmarshal(sessions[0].Body, &body)
	jsonEqual(t, "create_session", body, map[string]any{
		"workspaceId": "W1",
		"provides":    map[string]any{"gpu": []any{"A100"}, "fast": true},
		"accepts":     map[string]any{"region": []any{"eu"}},
	})

	upgrades := h.engine.Upgrades()
	if upgrades[0].Session != "S1" || upgrades[0].Query.Get("workspaceId") != "W1" {
		t.Errorf("connected with session %q to workspace %q", upgrades[0].Session, upgrades[0].Query.Get("workspaceId"))
	}
	// A development build doesn't say which version it is.
	if upgrades[0].Query.Has("version") {
		t.Errorf("a development build sent a version: %v", upgrades[0].Query)
	}

	declared := h.engine.Frames("declare_targets")[0]
	jsonEqual(t, "declare_targets", declared.Params, []any{
		map[string]any{"m": map[string]any{"workflow": []any{"wf"}, "task": []any{"t"}}},
		1,
	})
	if got := h.adapter.Discovered(); len(got) != 1 || strings.Join(got[0], ",") != "m" {
		t.Errorf("expected discovery of module m, got %v", got)
	}
	if len(h.engine.Requests("/api/register_manifests")) != 0 {
		t.Error("manifests were registered without being asked to be")
	}
}

func TestWorkspaceThatDoesntExistIsCreated(t *testing.T) {
	h := newHarness(t)
	h.engine.SetWorkspaces(map[string]map[string]any{
		// Archived, and so not the one, though it has the name.
		"W1": {"name": "dev", "state": "archived"},
	})
	h.start()

	created := h.engine.Requests("/api/create_workspace")
	if len(created) != 1 || !strings.Contains(string(created[0].Body), `"name":"dev"`) {
		t.Fatalf("expected the workspace to be created, got %v", created)
	}
	if got := h.engine.Upgrades()[0].Query.Get("workspaceId"); got != "W2" {
		t.Errorf("expected the new workspace's id, got %q", got)
	}
}

// A worker launched for a pool is given its session rather than opening
// one.
func TestGivenSessionIsUsedAsIs(t *testing.T) {
	h := newHarness(t)
	h.session = "pool-session"
	h.startRun()
	h.engine.Expect(t, "declare_targets")

	if n := len(h.engine.Requests("/api/create_session")); n != 0 {
		t.Errorf("expected no session to be created, got %d", n)
	}
	if got := h.engine.Upgrades()[0].Session; got != "pool-session" {
		t.Errorf("connected with session %q", got)
	}
}

// The session token is what authorises the data plane; a token the worker
// is configured with is what authorises the API.
func TestTokensAreSentWhereTheyBelong(t *testing.T) {
	h := newHarness(t)
	h.cfg.Token = "api-token"
	h.start()
	x := h.execute("R1:1:1")
	x.Send("log", map[string]any{"execution_id": "R1:1:1", "level": 2, "template": "hi"})
	logged := h.engine.WaitRequests(t, "/logs", 1)

	for _, path := range []string{"/topics/workspaces", "/api/create_session"} {
		if got := h.engine.Requests(path)[0].Authorization; got != "Bearer api-token" {
			t.Errorf("%s was sent %q", path, got)
		}
	}
	if got := logged[0].Authorization; got != "Bearer S1" {
		t.Errorf("logs were sent %q", got)
	}
}

func TestManifestsAreRegisteredWhenAsked(t *testing.T) {
	h := newHarness(t)
	limit, delay := 3, 250.0
	instruction := "Does a thing."
	annotation, def := "int", "2"
	h.adapter.Manifest.Targets[0] = adapter.TargetDefinition{
		Module: "m", Name: "wf", Type: "workflow",
		Parameters:  []adapter.Parameter{{Name: "a", Annotation: &annotation, Default: &def}, {Name: "b"}},
		WaitFor:     []any{0.0},
		Cache:       &adapter.CacheConfig{Params: true},
		Retries:     &adapter.RetriesConfig{Limit: &limit},
		Defer:       &adapter.DeferConfig{Params: []any{1.0}},
		DelayMs:     &delay,
		Memo:        true,
		Requires:    tags.Set{"gpu": {List: []string{"A100"}}},
		TimeoutMs:   5000,
		Streams:     &adapter.StreamsConfig{},
		Concurrency: &adapter.ConcurrencyConfig{Limit: 2},
		Instruction: &instruction,
	}
	h.register = true
	h.startRun()
	h.engine.Expect(t, "declare_targets")

	registered := h.engine.Requests("/api/register_manifests")
	if len(registered) != 1 {
		t.Fatalf("expected the manifests to be registered once, got %d", len(registered))
	}
	var body map[string]any
	_ = json.Unmarshal(registered[0].Body, &body)
	// Only workflows are registered; tasks are only declared.
	jsonEqual(t, "register_manifests", body, map[string]any{
		"workspaceId": "W1",
		"manifests": map[string]any{"m": map[string]any{"wf": map[string]any{
			"parameters":  []any{map[string]any{"name": "a", "annotation": "int", "default": "2"}, map[string]any{"name": "b"}},
			"waitFor":     []any{0},
			"cache":       map[string]any{"params": true, "max_age_ms": nil, "namespace": nil, "version": nil},
			"defer":       map[string]any{"params": []any{1}},
			"delayMs":     250,
			"retries":     map[string]any{"limit": 3, "backoff_min_ms": 0, "backoff_max_ms": 0},
			"recurrent":   false,
			"timeoutMs":   5000,
			"requires":    map[string]any{"gpu": []any{"A100"}},
			"instruction": "Does a thing.",
			"memo":        true,
			"streams":     map[string]any{"buffer": nil},
			"concurrency": map[string]any{"limit": 2, "params": nil, "namespace": nil},
		}}},
	})
}

func TestNoTargetsIsAnError(t *testing.T) {
	h := newHarness(t)
	h.adapter.Manifest.Targets = nil
	h.startRun()
	if err := h.exited(); !errors.Is(err, ErrNoTargets) {
		t.Fatalf("expected ErrNoTargets, got %v", err)
	}
}

// A module that fails to import stops a worker starting, unless it's been
// told to carry on with what did load.
func TestPartialDiscoveryIsAnErrorUnlessAllowed(t *testing.T) {
	h := newHarness(t)
	h.adapter.DiscoverStderr = "Traceback: broken module"
	h.adapter.DiscoverExit = 1
	h.startRun()
	if err := h.exited(); err == nil || !strings.Contains(err.Error(), "broken module") {
		t.Fatalf("expected discovery to fail with the adapter's diagnostics, got %v", err)
	}

	h = newHarness(t)
	h.adapter.DiscoverStderr = "Traceback: broken module"
	h.adapter.DiscoverExit = 1
	h.configure = func(w *Worker) { w.AllowPartialDiscovery = true }
	h.startRun()
	h.engine.Expect(t, "declare_targets")
}

func TestStopCommandIsPassedOnOnce(t *testing.T) {
	h := newHarness(t)
	h.start()
	select {
	case <-h.worker.StopRequested():
		t.Fatal("stop requested before the engine asked")
	default:
	}
	h.engine.Send("stop")
	h.engine.Send("stop")
	select {
	case <-h.worker.StopRequested():
	case <-time.After(workertest.Wait):
		t.Fatal("the stop wasn't passed on")
	}
	// The worker keeps running until whoever runs it stops it.
	h.execute("R1:1:1")
}

// Draining tells the engine to send nothing more.
func TestDrainTellsTheEngine(t *testing.T) {
	h := newHarness(t)
	h.start()
	if n := h.worker.Drain(context.Background(), 0); n != 0 {
		t.Fatalf("expected nothing running, got %d", n)
	}
	h.engine.Expect(t, "session_draining")
}
