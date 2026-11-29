package pool

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

func TestMain(m *testing.M) {
	workertest.RunAdapterIfRequested()
	os.Exit(m.Run())
}

// call is one call the pool made of its handler.
type call struct {
	method string
	args   []any
}

// recordingHandler records what the pool asks of the engine's side, and
// answers as a test tells it to: with nothing, unless answers has a
// function for the method.
type recordingHandler struct {
	mu      sync.Mutex
	calls   []call
	cursors map[string]int
	changed chan struct{}
	answers map[string]func(args []any) (any, error)
}

func newRecordingHandler() *recordingHandler {
	return &recordingHandler{
		cursors: make(map[string]int),
		changed: make(chan struct{}),
		answers: make(map[string]func([]any) (any, error)),
	}
}

// answer sets how calls to a method are answered.
func (h *recordingHandler) answer(method string, fn func(args []any) (any, error)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.answers[method] = fn
}

func (h *recordingHandler) call(method string, args ...any) (any, error) {
	h.mu.Lock()
	h.calls = append(h.calls, call{method, args})
	close(h.changed)
	h.changed = make(chan struct{})
	fn := h.answers[method]
	h.mu.Unlock()
	if fn == nil {
		return nil, nil
	}
	return fn(args)
}

// next waits for the next call to a method not already returned, and
// returns its arguments.
func (h *recordingHandler) next(t *testing.T, method string) []any {
	t.Helper()
	deadline := time.After(workertest.Wait)
	for {
		h.mu.Lock()
		for i := h.cursors[method]; i < len(h.calls); i++ {
			if h.calls[i].method == method {
				h.cursors[method] = i + 1
				args := h.calls[i].args
				h.mu.Unlock()
				return args
			}
		}
		h.cursors[method] = len(h.calls)
		changed := h.changed
		h.mu.Unlock()
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("expected a call to %s; calls were %s", method, h.sequence())
		}
	}
}

// sequence is the methods called so far, in order.
func (h *recordingHandler) sequence() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	methods := make([]string, len(h.calls))
	for i, c := range h.calls {
		methods[i] = c.method
	}
	return strings.Join(methods, " ")
}

// count is how many times a method has been called.
func (h *recordingHandler) count(method string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, c := range h.calls {
		if c.method == method {
			n++
		}
	}
	return n
}

func (h *recordingHandler) SubmitExecution(ctx context.Context, params *adapter.SubmitExecutionParams) (map[string]any, error) {
	r, err := h.call("SubmitExecution", params)
	m, _ := r.(map[string]any)
	return m, err
}

func (h *recordingHandler) Select(ctx context.Context, params *adapter.SelectParams) (*adapter.SelectResult, error) {
	r, err := h.call("Select", params)
	s, _ := r.(*adapter.SelectResult)
	return s, err
}

func (h *recordingHandler) PersistAsset(ctx context.Context, executionID string, paths map[string]string, metadata map[string]any, preResolved map[string][]any) (map[string]any, error) {
	r, err := h.call("PersistAsset", executionID, paths, metadata, preResolved)
	m, _ := r.(map[string]any)
	return m, err
}

func (h *recordingHandler) GetAsset(ctx context.Context, executionID string, assetID string) (map[string]any, error) {
	r, err := h.call("GetAsset", executionID, assetID)
	m, _ := r.(map[string]any)
	return m, err
}

func (h *recordingHandler) CatalogPublish(ctx context.Context, executionID, path string, value *adapter.Value) (int64, error) {
	r, err := h.call("CatalogPublish", executionID, path, value)
	n, _ := r.(int64)
	return n, err
}

func (h *recordingHandler) CatalogGet(ctx context.Context, executionID, path string, number *int64) (*adapter.CatalogGetResult, error) {
	r, err := h.call("CatalogGet", executionID, path, number)
	v, _ := r.(*adapter.CatalogGetResult)
	return v, err
}

func (h *recordingHandler) DownloadBlob(ctx context.Context, executionID, blobKey, targetPath string, offset, length *int64) error {
	_, err := h.call("DownloadBlob", executionID, blobKey, targetPath, offset, length)
	return err
}

func (h *recordingHandler) UploadBlob(ctx context.Context, executionID, sourcePath string) (string, error) {
	r, err := h.call("UploadBlob", executionID, sourcePath)
	s, _ := r.(string)
	return s, err
}

func (h *recordingHandler) Suspend(ctx context.Context, executionID string, executeAfter *int64, streamWait *adapter.StreamWait, catalogWait *adapter.CatalogWait) error {
	_, err := h.call("Suspend", executionID, executeAfter, streamWait, catalogWait)
	return err
}

func (h *recordingHandler) Cancel(ctx context.Context, executionID string, handles []adapter.SelectHandle) error {
	_, err := h.call("Cancel", executionID, handles)
	return err
}

func (h *recordingHandler) RegisterGroup(ctx context.Context, executionID string, groupID int, name *string, concurrency int) error {
	_, err := h.call("RegisterGroup", executionID, groupID, name, concurrency)
	return err
}

func (h *recordingHandler) RecordLog(ctx context.Context, executionID string, level int, template *string, values map[string]*adapter.Value) error {
	_, err := h.call("RecordLog", executionID, level, template, values)
	return err
}

func (h *recordingHandler) DefineMetric(ctx context.Context, executionID string, key string, definition map[string]any) error {
	_, err := h.call("DefineMetric", executionID, key, definition)
	return err
}

func (h *recordingHandler) RecordMetric(ctx context.Context, executionID string, key string, value float64, at *float64) error {
	_, err := h.call("RecordMetric", executionID, key, value, at)
	return err
}

func (h *recordingHandler) SetCheckpoints(ctx context.Context, executionID string, set map[string]*adapter.Value, reset []string) error {
	_, err := h.call("SetCheckpoints", executionID, set, reset)
	return err
}

func (h *recordingHandler) FlushCheckpoints(ctx context.Context, executionID string) error {
	_, err := h.call("FlushCheckpoints", executionID)
	return err
}

func (h *recordingHandler) FlushBuffers(ctx context.Context, executionID string) error {
	_, err := h.call("FlushBuffers", executionID)
	return err
}

func (h *recordingHandler) ReportResult(ctx context.Context, executionID string, result *adapter.Value) error {
	_, err := h.call("ReportResult", executionID, result)
	return err
}

func (h *recordingHandler) ReportError(ctx context.Context, executionID string, errorType, message, traceback string, retryable *bool) error {
	_, err := h.call("ReportError", executionID, errorType, message, traceback, retryable)
	return err
}

func (h *recordingHandler) ReportTimeout(ctx context.Context, executionID string) error {
	_, err := h.call("ReportTimeout", executionID)
	return err
}

func (h *recordingHandler) SubmitInput(ctx context.Context, params *adapter.SubmitInputParams) (string, error) {
	r, err := h.call("SubmitInput", params)
	s, _ := r.(string)
	return s, err
}

func (h *recordingHandler) NotifyTerminated(ctx context.Context, executionID string) error {
	_, err := h.call("NotifyTerminated", executionID)
	return err
}

func (h *recordingHandler) StreamRegister(ctx context.Context, executionID string, position int, buffer *int, timeoutMs *int) (*adapter.StreamRegisterResult, error) {
	r, err := h.call("StreamRegister", executionID, position, buffer, timeoutMs)
	v, _ := r.(*adapter.StreamRegisterResult)
	return v, err
}

func (h *recordingHandler) StreamAppend(ctx context.Context, executionID string, index int, sequence int, value *adapter.Value) error {
	_, err := h.call("StreamAppend", executionID, index, sequence, value)
	return err
}

func (h *recordingHandler) StreamClose(ctx context.Context, executionID string, index int, err *adapter.StreamCloseError, reason *string) error {
	_, callErr := h.call("StreamClose", executionID, index, err, reason)
	return callErr
}

func (h *recordingHandler) StreamSubscribe(ctx context.Context, executionID string, subscriptionID int, streamID string, fromSequence int, stride map[string]any, prefetch int) error {
	_, err := h.call("StreamSubscribe", executionID, subscriptionID, streamID, fromSequence, stride, prefetch)
	return err
}

func (h *recordingHandler) StreamAck(ctx context.Context, executionID string, subscriptionID int, count int, sequence int) error {
	_, err := h.call("StreamAck", executionID, subscriptionID, count, sequence)
	return err
}

func (h *recordingHandler) StreamUnsubscribe(ctx context.Context, executionID string, subscriptionID int) error {
	_, err := h.call("StreamUnsubscribe", executionID, subscriptionID)
	return err
}

// poolFixture is a started pool with a recording handler, stand-in adapter
// processes and a stream-timer clock the test controls.
type poolFixture struct {
	pool    *Pool
	handler *recordingHandler
	adapter *workertest.Adapter
	clock   *workertest.Clock
}

func startPool(t *testing.T, concurrency int) *poolFixture {
	t.Helper()
	adp := workertest.NewAdapter(t)
	t.Setenv("TMPDIR", t.TempDir())
	handler := newRecordingHandler()
	clock := workertest.NewClock()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := NewPool(adp.CommandAdapter(), concurrency, handler, logger)
	p.streamTimers.afterFunc = func(d time.Duration, f func()) timer { return clock.AfterFunc(d, f) }
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	return &poolFixture{pool: p, handler: handler, adapter: adp, clock: clock}
}

// execute runs m/t as the given execution, and returns the process it
// was given to.
func (f *poolFixture) execute(t *testing.T, id string, timeoutMs int64) *workertest.Executor {
	t.Helper()
	if err := f.pool.Execute(context.Background(), id, "m", "t", nil, timeoutMs, nil, nil); err != nil {
		t.Fatal(err)
	}
	return f.adapter.NextExecute(t)
}

// mustSequence checks the handler's calls include these, in this order.
func (f *poolFixture) mustSequence(t *testing.T, methods ...string) {
	t.Helper()
	got := strings.Fields(f.handler.sequence())
	i := 0
	for _, m := range got {
		if i < len(methods) && m == methods[i] {
			i++
		}
	}
	if i < len(methods) {
		t.Fatalf("expected calls in the order %v, got %v", methods, got)
	}
}

func errorf(format string, args ...any) func([]any) (any, error) {
	return func([]any) (any, error) { return nil, fmt.Errorf(format, args...) }
}
