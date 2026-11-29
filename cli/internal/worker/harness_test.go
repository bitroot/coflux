package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
	"github.com/bitroot/coflux/cli/internal/config"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

func TestMain(m *testing.M) {
	workertest.RunAdapterIfRequested()
	os.Exit(m.Run())
}

// harness runs a worker against a stand-in engine and stand-in adapter
// processes.
type harness struct {
	t       *testing.T
	engine  *workertest.Engine
	adapter *workertest.Adapter
	cfg     *config.Config
	worker  *Worker
	logs    *syncBuffer

	// What the worker is started with: a session it's given, whether it
	// registers its manifests, and anything else to set on it first.
	session   string
	register  bool
	configure func(*Worker)

	// Each wait the worker asks for before reconnecting, in order. While
	// reconnects are held, the worker waits for release.
	waits   chan time.Duration
	mu      sync.Mutex
	held    bool
	release chan time.Time

	cancel context.CancelFunc
	done   chan error
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	engine := workertest.NewEngine(t)
	adp := workertest.NewAdapter(t)
	adp.Manifest = adapter.DiscoveryManifest{Targets: []adapter.TargetDefinition{
		{Module: "m", Name: "wf", Type: "workflow"},
		{Module: "m", Name: "t", Type: "task"},
	}}
	// Everything a worker writes to the temporary directory (execution
	// directories, its blob cache) goes where the test cleans up.
	t.Setenv("TMPDIR", t.TempDir())
	return &harness{
		t:       t,
		engine:  engine,
		adapter: adp,
		cfg: &config.Config{
			Host:      engine.Host,
			Workspace: "dev",
			Worker:    config.WorkerConfig{Concurrency: 1},
			Blobs:     config.BlobsConfig{Threshold: 100},
			Logs:      config.LogsConfig{BatchSize: 100},
			Metrics:   config.MetricsConfig{BatchSize: 1},
		},
		logs:    &syncBuffer{},
		waits:   make(chan time.Duration, 100),
		release: make(chan time.Time),
	}
}

// start runs the worker, and waits for it to declare its targets.
func (h *harness) start() {
	h.t.Helper()
	h.startRun()
	h.engine.Expect(h.t, "declare_targets")
}

// startRun runs the worker without waiting for anything.
func (h *harness) startRun() {
	h.t.Helper()
	logger := slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h.worker = New(h.cfg, h.adapter.CommandAdapter(), h.session, logger)
	// Quiet unless a test wants them.
	h.worker.heartbeatInterval = time.Hour
	h.worker.after = func(d time.Duration) <-chan time.Time {
		h.waits <- d
		h.mu.Lock()
		held := h.held
		h.mu.Unlock()
		if held {
			return h.release
		}
		now := make(chan time.Time, 1)
		now <- time.Now()
		return now
	}
	if h.configure != nil {
		h.configure(h.worker)
	}

	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.done = make(chan error, 1)
	go func() { h.done <- h.worker.Run(ctx, []string{"m"}, h.register) }()
	h.t.Cleanup(h.stop)
}

func (h *harness) stop() {
	h.cancel()
	select {
	case <-h.done:
	case <-time.After(10 * time.Second):
		h.t.Error("the worker didn't stop")
	}
}

// exited waits for Run to return, and returns its error.
func (h *harness) exited() error {
	h.t.Helper()
	select {
	case err := <-h.done:
		h.done <- err
		return err
	case <-time.After(workertest.Wait):
		h.t.Fatal("the worker kept running")
		return nil
	}
}

// holdReconnects makes the worker wait, once disconnected, until
// reconnect is called.
func (h *harness) holdReconnects() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.held = true
}

// reconnect lets a held worker connect again.
func (h *harness) reconnect() {
	h.t.Helper()
	select {
	case h.release <- time.Now():
	case <-time.After(workertest.Wait):
		h.t.Fatal("the worker wasn't waiting to reconnect")
	}
}

// disconnected waits for the worker to have lost its connection and to
// be waiting before connecting again, and returns how long it means to
// wait.
func (h *harness) disconnected() time.Duration {
	h.t.Helper()
	select {
	case d := <-h.waits:
		return d
	case <-time.After(workertest.Wait):
		h.t.Fatal("the worker didn't notice it was disconnected")
		return 0
	}
}

// execute has the engine assign an execution of m/t, and returns the
// process it was given to.
func (h *harness) execute(id string, arguments ...any) *workertest.Executor {
	h.t.Helper()
	return h.executeWith(id, arguments, nil, nil, nil)
}

// executeWith assigns an execution with the optional parameters of the
// execute command: a timeout, streams config and checkpoints.
func (h *harness) executeWith(id string, arguments []any, timeoutMs any, streams any, checkpoints any) *workertest.Executor {
	h.t.Helper()
	if arguments == nil {
		arguments = []any{}
	}
	runID, _, _ := strings.Cut(id, ":")
	h.engine.Send("execute", id, "m", "t", arguments, runID, "W1", timeoutMs, streams, checkpoints)
	x := h.adapter.NextExecute(h.t)
	if x.ExecutionID() != id {
		h.t.Fatalf("the process was given %s, not %s", x.ExecutionID(), id)
	}
	return x
}

// finished waits until the pool has finished with an execution and
// started a process to replace it, which it does only once it has told
// the worker everything about it. n is how many processes there should
// then have been in all.
func (h *harness) finished(n int) {
	h.t.Helper()
	h.adapter.WaitSpawned(h.t, n)
}

// syncBuffer is a buffer a logger can write to while a test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// jsonEqual compares values by their JSON encoding, so that a test can
// write what it expects with Go literals.
func jsonEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	normalise := func(v any) any {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("encoding %v: %v", v, err)
		}
		var out any
		_ = json.Unmarshal(data, &out)
		return out
	}
	if g, w := normalise(got), normalise(want); !reflect.DeepEqual(g, w) {
		gotJSON, _ := json.Marshal(g)
		wantJSON, _ := json.Marshal(w)
		t.Errorf("%s:\n got  %s\n want %s", what, gotJSON, wantJSON)
	}
}

// inline is a value as an adapter sends one inline.
func inline(value any) map[string]any {
	return map[string]any{"type": "inline", "format": "json", "value": value, "references": []any{}}
}

// rawJSON decodes JSON, for comparing with jsonEqual.
func rawJSON(data []byte) any {
	var v any
	_ = json.Unmarshal(data, &v)
	return v
}
