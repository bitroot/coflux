package pool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
)

// ExecutionHandler is called when an executor needs to interact with the engine
type ExecutionHandler interface {
	// SubmitExecution submits a child execution
	SubmitExecution(ctx context.Context, params *adapter.SubmitExecutionParams) (map[string]any, error)
	// Select waits for the first of one or more handles (executions/inputs) to resolve
	Select(ctx context.Context, params *adapter.SelectParams) (*adapter.SelectResult, error)
	// PersistAsset persists files as an asset
	PersistAsset(ctx context.Context, executionID string, paths map[string]string, metadata map[string]any, preResolved map[string][]any) (map[string]any, error)
	// GetAsset retrieves asset entries
	GetAsset(ctx context.Context, executionID string, assetID string) (map[string]any, error)
	// CatalogPublish publishes a value at a catalog path and returns the
	// resulting version's number.
	CatalogPublish(ctx context.Context, executionID, path string, value *adapter.Value) (int64, error)
	// CatalogGet resolves the latest version at a path as of the execution's
	// snapshot, or a named one. A nil result means nothing is there yet.
	CatalogGet(ctx context.Context, executionID, path string, number *int64) (*adapter.CatalogGetResult, error)
	// DownloadBlob downloads a blob, or a byte range of one, to a local file
	DownloadBlob(ctx context.Context, executionID, blobKey, targetPath string, offset, length *int64) error
	// UploadBlob uploads a local file as a blob
	UploadBlob(ctx context.Context, executionID, sourcePath string) (string, error)
	// Suspend suspends an execution
	Suspend(ctx context.Context, executionID string, executeAfter *int64, streamWait *adapter.StreamWait, catalogWait *adapter.CatalogWait) error
	// Cancel cancels one or more handles (executions and/or inputs)
	Cancel(ctx context.Context, executionID string, handles []adapter.SelectHandle) error
	// RegisterGroup registers a group for organizing child executions.
	// Concurrency limits how many of the group's children run at once (0 = no limit).
	RegisterGroup(ctx context.Context, executionID string, groupID int, name *string, concurrency int) error
	// RecordLog records a log message (level: 0=debug, 1=stdout, 2=info, 3=stderr, 4=warning, 5=error)
	// Template is the message template; values are the adapter's, as it sent them
	RecordLog(ctx context.Context, executionID string, level int, template *string, values map[string]*adapter.Value) error
	// DefineMetric defines a metric for an execution (metadata only)
	DefineMetric(ctx context.Context, executionID string, key string, definition map[string]any) error
	// RecordMetric records a metric data point
	RecordMetric(ctx context.Context, executionID string, key string, value float64, at *float64) error
	// SetCheckpoints records a checkpoint delta. Writes are throttled, so this
	// returns before the delta necessarily reaches the engine.
	SetCheckpoints(ctx context.Context, executionID string, set map[string]*adapter.Value, reset []string) error
	// FlushCheckpoints delivers anything buffered for the execution and
	// returns once the engine has acknowledged it.
	FlushCheckpoints(ctx context.Context, executionID string) error
	// FlushBuffers delivers everything buffered on the execution's behalf —
	// checkpoints, metrics and logs — and returns once the engine has
	// acknowledged it.
	FlushBuffers(ctx context.Context, executionID string) error
	// ReportResult reports execution completion
	ReportResult(ctx context.Context, executionID string, result *adapter.Value) error
	// ReportError reports execution failure
	ReportError(ctx context.Context, executionID string, errorType, message, traceback string, retryable *bool) error
	// ReportTimeout reports that an execution timed out
	ReportTimeout(ctx context.Context, executionID string) error
	// SubmitInput creates an input request and returns its external ID
	SubmitInput(ctx context.Context, params *adapter.SubmitInputParams) (string, error)
	// NotifyTerminated notifies the engine that an execution's process has exited
	NotifyTerminated(ctx context.Context, executionID string) error
	// StreamRegister declares an execution's k-th stream (`position`).
	// The engine allocates the stream's index within its step and decides
	// whether the registration resumes a stream paused by a suspend; the
	// result carries the stream's id, its index and the head to sequence
	// from. Buffer is the optional backpressure budget; nil means
	// unbounded (no flow control). TimeoutMs is the optional idle-timeout
	// budget (milliseconds); enforced at the worker/CLI, recorded by the
	// engine for display.
	StreamRegister(ctx context.Context, executionID string, position int, buffer *int, timeoutMs *int) (*adapter.StreamRegisterResult, error)
	// StreamAppend appends an item to a stream. Sequence is worker-assigned,
	// monotonic per stream — it identifies the item within its stream.
	StreamAppend(ctx context.Context, executionID string, index int, sequence int, value *adapter.Value) error
	// StreamClose closes a stream. ``reason`` is "complete" | "errored" | "timeout".
	// When nil, inferred from ``err`` (nil→complete, non-nil→errored).
	StreamClose(ctx context.Context, executionID string, index int, err *adapter.StreamCloseError, reason *string) error
	// StreamSubscribe opens a consumer subscription to a stream by its
	// id (`<run>:<step>_<index>`). `stride` is an optional
	// {"start", "stop", "step"} map restricting which positions are
	// delivered; nil means no filtering.
	StreamSubscribe(ctx context.Context, executionID string, subscriptionID int, streamID string, fromSequence int, stride map[string]any, prefetch int) error
	// StreamAck reports consumer progress. `count` and `sequence` are
	// cumulative — how many items have been processed, and the highest
	// sequence among them. Frees delivery credit server-side.
	StreamAck(ctx context.Context, executionID string, subscriptionID int, count int, sequence int) error
	// StreamUnsubscribe drops a consumer subscription.
	StreamUnsubscribe(ctx context.Context, executionID string, subscriptionID int) error
}

// Pool manages executor processes. Each executor handles one execution then
// exits. The pool maintains warm (pre-spawned) executors as an optimisation
// and falls back to on-demand spawning when none are available.
type Pool struct {
	adapter     adapter.Adapter
	concurrency int
	warmTarget  int
	handler     ExecutionHandler
	logger      *slog.Logger

	mu      sync.Mutex
	warm    []*adapter.Executor          // idle, ready executors
	busy    map[string]*adapter.Executor // executionID -> running executor
	aborted map[string]bool              // executions aborted by the engine
	// Executions being got ready, before Execute, and whether each has been
	// aborted since. Drain waits for them, as it does for those running.
	preparing   map[string]bool
	preparingWg sync.WaitGroup
	draining    bool // set during Drain: skip warm spawning, but still accept Execute
	shutdown    bool // set during Stop: refuse Execute entirely
	cancel      context.CancelFunc
	ctx         context.Context
	wg          sync.WaitGroup // tracks runExecution goroutines

	// Idle-timeout timers for registered streams. Registered when the
	// adapter sends stream_register with a timeout_ms, reset on each
	// stream_append, cleared on stream_close or execution end. On fire,
	// the pool reports a close with reason="timeout" to the engine and
	// pushes stream_force_close to the adapter.
	streamTimers *streamTimers
}

// NewPool creates a new executor pool.
// concurrency is the maximum number of concurrent executions.
// warmTarget is the number of warm executors to try to maintain.
func NewPool(adp adapter.Adapter, concurrency int, handler ExecutionHandler, logger *slog.Logger) *Pool {
	if logger == nil {
		logger = slog.Default()
	}
	warmTarget := concurrency
	if warmTarget > 4 {
		warmTarget = 4
	}
	p := &Pool{
		adapter:     adp,
		concurrency: concurrency,
		warmTarget:  warmTarget,
		handler:     handler,
		logger:      logger,
		busy:        make(map[string]*adapter.Executor),
		aborted:     make(map[string]bool),
		preparing:   make(map[string]bool),
	}
	p.streamTimers = newStreamTimers(p.onStreamTimeout)
	return p
}

// onStreamTimeout is invoked by the stream-timers registry when a
// stream's idle deadline elapses. Reports the close to the engine with
// reason="timeout" and notifies the adapter so its producer thread
// stops trying to append. Runs on a goroutine owned by time.AfterFunc.
func (p *Pool) onStreamTimeout(key streamKey) {
	logger := p.logger.With("execution_id", key.executionID, "stream_index", key.index)
	logger.Info("stream idle timeout elapsed")

	reason := "timeout"
	if err := p.handler.StreamClose(p.ctx, key.executionID, key.index, nil, &reason); err != nil {
		logger.Error("failed to report stream timeout close", "error", err)
	}

	// Tell the adapter so its producer thread stops. Best-effort —
	// PushToExecutor is a no-op if the adapter has already exited.
	if err := p.PushToExecutor(key.executionID, "stream_force_close", map[string]any{
		"execution_id": key.executionID,
		"index":        key.index,
		"reason":       "timeout",
	}); err != nil {
		logger.Warn("failed to push stream_force_close", "error", err)
	}
}

// Start initializes the pool by spawning warm executors (best-effort).
func (p *Pool) Start(ctx context.Context) error {
	p.ctx, p.cancel = context.WithCancel(ctx)

	p.mu.Lock()
	defer p.mu.Unlock()

	for i := 0; i < p.warmTarget; i++ {
		exec, err := p.spawnExecutor(p.ctx)
		if err != nil {
			p.logger.Warn("failed to spawn warm executor", "error", err)
			continue
		}
		p.warm = append(p.warm, exec)
	}

	return nil
}

func (p *Pool) spawnExecutor(ctx context.Context) (*adapter.Executor, error) {
	exec, err := p.adapter.SpawnExecutor(ctx)
	if err != nil {
		return nil, err
	}

	if err := exec.WaitReady(ctx); err != nil {
		_ = exec.Close()
		return nil, fmt.Errorf("executor not ready: %w", err)
	}

	return exec, nil
}

// SetStreamTimerPaused stops or restarts a producer stream's idle
// countdown. The engine pauses it while every consumer of the stream is
// suspended waiting on it, so a consumer's nap can't time out the
// producer it is waiting for.
func (p *Pool) SetStreamTimerPaused(executionID string, index int, paused bool) {
	p.streamTimers.SetPaused(streamKey{executionID, index}, paused)
}

// ErrAborted is Execute declining an execution that was aborted while it was
// being got ready.
var ErrAborted = errors.New("execution was aborted")

// Prepare says an execution is being got ready, so that it can be aborted, and
// is waited for by Drain, before it's running. The function it returns has to
// be called once Execute has been, or won't be.
func (p *Pool) Prepare(executionID string) (done func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.preparing[executionID] = false
	p.preparingWg.Add(1)
	return func() {
		p.mu.Lock()
		delete(p.preparing, executionID)
		p.mu.Unlock()
		p.preparingWg.Done()
	}
}

// Execute runs a target. Uses a warm executor if available, otherwise spawns
// one on demand. Returns an error if spawning fails (caller should report to engine).
// timeoutMs, if > 0, enforces a wall-clock timeout on the execution.
// streams (if non-nil) is the default stream config — forwarded to the
// adapter so generator-bodied tasks and cf.stream(...) calls pick it up.
func (p *Pool) Execute(ctx context.Context, executionID, module, target string, arguments []adapter.Argument, timeoutMs int64, streams *adapter.StreamsConfig, checkpoints map[string]*adapter.Value) error {
	p.mu.Lock()
	if p.shutdown {
		p.mu.Unlock()
		return fmt.Errorf("pool is shut down")
	}

	var exec *adapter.Executor
	if len(p.warm) > 0 {
		exec = p.warm[0]
		p.warm = p.warm[1:]
	}
	p.mu.Unlock()

	// No warm executor available — spawn on demand
	if exec == nil {
		var err error
		exec, err = p.spawnExecutor(ctx)
		if err != nil {
			return fmt.Errorf("failed to spawn executor: %w", err)
		}
	}

	// Add to busy and wg under the same mutex so Drain can observe both
	// atomically (otherwise Drain can read busy=0 before wg is incremented,
	// race wg.Wait, and miss an in-flight execution).
	p.mu.Lock()
	if p.shutdown || p.preparing[executionID] {
		err := ErrAborted
		if p.shutdown {
			err = errors.New("pool is shut down")
		}
		p.mu.Unlock()
		_ = exec.Close()
		return err
	}
	p.busy[executionID] = exec
	p.wg.Add(1)
	p.mu.Unlock()

	go p.runExecution(ctx, exec, executionID, module, target, arguments, timeoutMs, streams, checkpoints)

	return nil
}

func (p *Pool) runExecution(ctx context.Context, exec *adapter.Executor, executionID, module, target string, arguments []adapter.Argument, timeoutMs int64, streams *adapter.StreamsConfig, checkpoints map[string]*adapter.Value) {
	defer p.wg.Done()

	// Create a temporary directory for this execution
	workingDir, err := os.MkdirTemp("", "coflux-exec-*")
	if err != nil {
		p.logger.Error("failed to create temp dir for execution", "error", err, "execution_id", executionID)
		p.handler.ReportError(ctx, executionID, "internal", fmt.Sprintf("failed to create temp dir: %s", err.Error()), "", nil)
		p.finishExecution(executionID, exec)
		p.handler.NotifyTerminated(ctx, executionID)
		return
	}

	logger := p.logger.With("execution_id", executionID, "module", module, "target", target)

	// Send execute command
	if err := exec.SendExecute(executionID, module, target, arguments, workingDir, streams, checkpoints); err != nil {
		logger.Error("failed to send execute command", "error", err)
		p.handler.ReportError(ctx, executionID, "internal", err.Error(), "", nil)
		os.RemoveAll(workingDir)
		p.finishExecution(executionID, exec)
		p.handler.NotifyTerminated(ctx, executionID)
		return
	}

	// Set up timeout: create a derived context that cancels when the timeout fires.
	// exec.Receive() selects on ctx.Done(), so this will interrupt the blocking read.
	execCtx := ctx
	var cancelTimeout context.CancelFunc
	if timeoutMs > 0 {
		logger.Debug("timeout configured", "timeout_ms", timeoutMs)
		execCtx, cancelTimeout = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
		defer cancelTimeout()
	}
	timedOut := false
	// Once the adapter has reported a result, a subsequent EOF is the
	// expected natural exit (after any stream drain completes). Don't
	// treat that as a failure to receive.
	resultReported := false

	// Handle messages until execution completes
loop:
	for {
		msg, err := exec.Receive(execCtx)
		if err != nil {
			// Check if this was a timeout
			if execCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
				if resultReported && exec.IsClosed() {
					// It had finished, and only we were late: its result can
					// have had to wait for a connection.
					execCtx = ctx
					continue
				}
				logger.Info("execution timed out", "timeout_ms", timeoutMs)
				timedOut = true
				p.mu.Lock()
				p.aborted[executionID] = true
				p.mu.Unlock()
				_ = exec.Close()
				break
			}

			// If the execution was aborted by the engine (e.g., after suspend),
			// the process was killed intentionally. Don't report an error —
			// the engine already knows the execution state.
			p.mu.Lock()
			aborted := p.aborted[executionID]
			p.mu.Unlock()
			if aborted {
				logger.Info("execution aborted")
				logger.Debug("aborted executor exit", "error", err)
			} else if resultReported {
				// Clean exit after result + stream drain.
				logger.Debug("executor exited after result", "error", err)
			} else {
				logger.Error("failed to receive message", "error", err)
				// The adapter died without reporting anything — the case
				// checkpoints exist for. Whatever it managed to write is what
				// the retry should resume from, so land it before the error
				// schedules that retry.
				p.flushCheckpoints(ctx, executionID, "crash", logger)
				p.handler.ReportError(ctx, executionID, "internal", err.Error(), "", nil)
			}
			break
		}

		method, id, params, err := adapter.ParseMessage(msg)
		if err != nil {
			logger.Error("failed to parse message", "error", err)
			continue
		}

		switch method {
		case "execution_result":
			// Don't break the loop here — a streaming task keeps sending
			// stream_append/stream_close messages after the result is
			// committed. Stop reading only when the adapter process exits
			// (Receive returns an error), which happens after wait_all in
			// the adapter drains every generator.
			// Not with the deadline, which it has met.
			p.handleExecutionResult(ctx, executionID, params, logger)
			resultReported = true

		case "execution_error":
			// Error is terminal — a task that raised before yielding any
			// generators has nothing to stream. Stop reading.
			p.handleExecutionError(ctx, executionID, params, logger)
			break loop

		case "log":
			p.handleLog(execCtx, executionID, params, logger)

		case "define_metric":
			p.handleDefineMetric(execCtx, executionID, params, logger)

		case "metric":
			p.handleMetric(execCtx, executionID, params, logger)

		case "checkpoint_update":
			// Handled inline rather than dispatched async like the requests
			// below, even though the leading-edge write does hit the engine:
			// deltas are last-write-wins per name, so two goroutines racing
			// to merge them could leave the older value as the stored one.
			// The engine call is a short-lived orchestration call, and the
			// throttle means at most one per window per execution.
			p.handleCheckpointUpdate(execCtx, executionID, params, logger)

		case "submit_execution", "select", "persist_asset", "get_asset", "catalog_publish", "catalog_get", "suspend", "cancel", "download_blob", "upload_blob", "submit_input", "flush", "stream_register":
			// Dispatch async: these can block on the engine (e.g. a
			// `select` that waits for a child execution). Blocking the
			// message loop here would stop us reading the adapter's
			// subsequent messages — including stream_append from a
			// stream-producing task that hasn't finished yet — creating
			// a deadlock between the waiting select and the consumer
			// that's holding it up.
			go p.handleRequest(execCtx, exec, method, *id, params, logger)

		case "register_group":
			p.handleRegisterGroup(execCtx, executionID, params, logger)

		case "stream_append":
			p.handleStreamAppend(execCtx, executionID, params, logger)

		case "stream_close":
			p.handleStreamClose(execCtx, executionID, params, logger)

		case "stream_subscribe":
			p.handleStreamSubscribe(execCtx, executionID, params, logger)

		case "stream_ack":
			p.handleStreamAck(execCtx, executionID, params, logger)

		case "stream_unsubscribe":
			p.handleStreamUnsubscribe(execCtx, executionID, params, logger)

		default:
			err := fmt.Errorf("unknown message method: %s", method)
			logger.Error("unknown message method", "method", method)
			p.flushCheckpoints(ctx, executionID, "error", logger)
			p.handler.ReportError(ctx, executionID, "internal", err.Error(), "", nil)
			break loop
		}
	}

	// Report timeout to the engine if the execution timed out. execCtx is
	// already past its deadline, so the flush goes via ctx.
	if timedOut {
		p.flushCheckpoints(ctx, executionID, "timeout", logger)
		if err := p.handler.ReportTimeout(ctx, executionID); err != nil {
			logger.Error("failed to report timeout", "error", err)
		}
	}

	// Wait for the executor process to exit. With one-shot executors, the
	// Python process exits on its own after sending the result. Give it a
	// reasonable timeout before force-killing.
	if err := exec.Wait(5 * time.Second); err != nil {
		logger.Warn("executor exit", "error", err)
	}

	// Clean up temp dir
	os.RemoveAll(workingDir)

	// Backstop for the paths that reach here without having reported anything
	// — principally a server-side abort, where nothing above ran a flush. Every
	// path that does report has already flushed, so this is normally a no-op
	// against an empty buffer. Uses ctx rather than execCtx, which may already
	// be cancelled by a timeout.
	p.flushCheckpoints(ctx, executionID, "termination", logger)

	// Remove from busy tracking and notify the engine that the process has
	// exited. This frees the concurrency slot on the engine side.
	p.finishExecution(executionID, nil)
	p.handler.NotifyTerminated(ctx, executionID)

	// Try to maintain warm pool
	p.tryWarm()
}

// finishExecution removes an execution from busy tracking and closes the
// executor if provided.
func (p *Pool) finishExecution(executionID string, execToClose *adapter.Executor) {
	p.mu.Lock()
	delete(p.busy, executionID)
	delete(p.aborted, executionID)
	p.mu.Unlock()

	// Drop any lingering stream timers for this execution. The engine
	// will synthesise :lifecycle closures for streams still open at
	// this point — we don't want a timer fire racing that.
	p.streamTimers.ClearExecution(executionID)

	if execToClose != nil {
		_ = execToClose.Close()
	}
}

// tryWarm attempts to spawn a warm executor if below the warm target and
// concurrency limit. Failures are silently ignored — warming is best-effort.
func (p *Pool) tryWarm() {
	p.mu.Lock()
	if p.shutdown || p.draining || len(p.warm)+len(p.busy) >= p.concurrency || len(p.warm) >= p.warmTarget {
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()

	exec, err := p.spawnExecutor(p.ctx)
	if err != nil {
		p.logger.Debug("failed to spawn warm executor", "error", err)
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Re-check limits after spawning (another execution may have started)
	if p.shutdown || p.draining || len(p.warm)+len(p.busy) >= p.concurrency || len(p.warm) >= p.warmTarget {
		_ = exec.Close()
		return
	}
	p.warm = append(p.warm, exec)
}

func (p *Pool) handleExecutionResult(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var result struct {
		ExecutionID string         `json:"execution_id"`
		Result      *adapter.Value `json:"result"`
	}
	if err := json.Unmarshal(params, &result); err != nil {
		logger.Error("failed to parse execution result", "error", err)
		return
	}

	// A recurrent step's successor is created off the back of this, so a
	// trailing write that hasn't reached the engine yet would be lost to the
	// next iteration.
	p.flushCheckpoints(ctx, executionID, "result", logger)

	if err := p.handler.ReportResult(ctx, executionID, result.Result); err != nil {
		logger.Error("failed to report result", "error", err)
	}
}

func (p *Pool) handleExecutionError(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var result struct {
		ExecutionID string `json:"execution_id"`
		Error       struct {
			Type      string `json:"type"`
			Message   string `json:"message"`
			Traceback string `json:"traceback"`
			Retryable *bool  `json:"retryable,omitempty"`
		} `json:"error"`
	}
	if err := json.Unmarshal(params, &result); err != nil {
		logger.Error("failed to parse execution error", "error", err)
		return
	}

	// A failing execution's checkpoint is exactly what its retry needs, and
	// the retry is scheduled off this.
	p.flushCheckpoints(ctx, executionID, "error", logger)

	if err := p.handler.ReportError(ctx, executionID, result.Error.Type, result.Error.Message, result.Error.Traceback, result.Error.Retryable); err != nil {
		logger.Error("failed to report error", "error", err)
	}
}

// flushCheckpoints lands anything buffered for the execution, and must precede
// every report that puts the execution into a terminal state.
//
// The report is what schedules the successor — retry, recurrence or
// resumption — and the successor reads the checkpoint as it starts, so a
// delta still sitting in the buffer at that point is one the successor may
// miss. Where the report also records a completion (a timeout, say) it's worse
// than a race: the engine refuses checkpoint writes against a completed
// execution, so a later flush is rejected outright and the delta is stranded
// in a buffer nothing will drain.
func (p *Pool) flushCheckpoints(ctx context.Context, executionID, before string, logger *slog.Logger) {
	if err := p.handler.FlushCheckpoints(ctx, executionID); err != nil {
		logger.Error("failed to flush checkpoints", "before", before, "error", err)
	}
}

func (p *Pool) handleLog(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var logMsg struct {
		ExecutionID string                    `json:"execution_id"`
		Level       int                       `json:"level"`
		Template    *string                   `json:"template"`
		Values      map[string]*adapter.Value `json:"values"`
	}
	if err := json.Unmarshal(params, &logMsg); err != nil {
		logger.Error("failed to parse log message", "error", err)
		return
	}

	if err := p.handler.RecordLog(ctx, logMsg.ExecutionID, logMsg.Level, logMsg.Template, logMsg.Values); err != nil {
		logger.Error("failed to record log", "error", err)
	}
}

func (p *Pool) handleDefineMetric(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var msg struct {
		ExecutionID string         `json:"execution_id"`
		Key         string         `json:"key"`
		Definition  map[string]any `json:"definition"`
	}
	if err := json.Unmarshal(params, &msg); err != nil {
		logger.Error("failed to parse define_metric message", "error", err)
		return
	}

	if err := p.handler.DefineMetric(ctx, msg.ExecutionID, msg.Key, msg.Definition); err != nil {
		logger.Error("failed to define metric", "error", err)
	}
}

func (p *Pool) handleMetric(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var metricMsg struct {
		ExecutionID string   `json:"execution_id"`
		Key         string   `json:"key"`
		Value       float64  `json:"value"`
		At          *float64 `json:"at,omitempty"`
	}
	if err := json.Unmarshal(params, &metricMsg); err != nil {
		logger.Error("failed to parse metric message", "error", err)
		return
	}

	if err := p.handler.RecordMetric(ctx, metricMsg.ExecutionID, metricMsg.Key, metricMsg.Value, metricMsg.At); err != nil {
		logger.Error("failed to record metric", "error", err)
	}
}

func (p *Pool) handleCheckpointUpdate(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var req adapter.CheckpointUpdateParams
	if err := json.Unmarshal(params, &req); err != nil {
		logger.Error("failed to parse checkpoint_update message", "error", err)
		return
	}

	if err := p.handler.SetCheckpoints(ctx, req.ExecutionID, req.Set, req.Reset); err != nil {
		logger.Error("failed to record checkpoints", "error", err)
	}
}

func (p *Pool) handleRegisterGroup(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var req adapter.RegisterGroupParams
	if err := json.Unmarshal(params, &req); err != nil {
		logger.Error("failed to parse register_group message", "error", err)
		return
	}

	if err := p.handler.RegisterGroup(ctx, req.ExecutionID, req.GroupID, req.Name, req.Concurrency); err != nil {
		logger.Error("failed to register group", "error", err)
	}
}

func (p *Pool) handleStreamAppend(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var req adapter.StreamAppendParams
	if err := json.Unmarshal(params, &req); err != nil {
		logger.Error("failed to parse stream_append message", "error", err)
		return
	}

	// Reset the idle-timeout timer first so an in-flight timer fire
	// doesn't race a successful append. Harmless if no timer is
	// registered for this stream.
	p.streamTimers.Reset(streamKey{req.ExecutionID, req.Index})

	if err := p.handler.StreamAppend(ctx, req.ExecutionID, req.Index, req.Sequence, req.Value); err != nil {
		logger.Error("failed to append stream item", "error", err)
	}
}

func (p *Pool) handleStreamClose(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var req adapter.StreamCloseParams
	if err := json.Unmarshal(params, &req); err != nil {
		logger.Error("failed to parse stream_close message", "error", err)
		return
	}

	// Clear the timer; harmless if none was registered. If the timer
	// had already fired (Clear returns false), the timeout path has
	// already reported the close and the engine will dedupe this
	// forward via ``:already_closed``.
	p.streamTimers.Clear(streamKey{req.ExecutionID, req.Index})

	if err := p.handler.StreamClose(ctx, req.ExecutionID, req.Index, req.Error, nil); err != nil {
		logger.Error("failed to close stream", "error", err)
	}
}

func (p *Pool) handleStreamSubscribe(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var req adapter.StreamSubscribeParams
	if err := json.Unmarshal(params, &req); err != nil {
		logger.Error("failed to parse stream_subscribe message", "error", err)
		return
	}

	if err := p.handler.StreamSubscribe(
		ctx,
		req.ExecutionID,
		req.SubscriptionID,
		req.StreamID,
		req.FromSequence,
		req.Stride,
		req.Prefetch,
	); err != nil {
		logger.Error("failed to subscribe to stream", "error", err)
	}
}

func (p *Pool) handleStreamAck(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var req adapter.StreamAckParams
	if err := json.Unmarshal(params, &req); err != nil {
		logger.Error("failed to parse stream_ack message", "error", err)
		return
	}

	if err := p.handler.StreamAck(ctx, req.ExecutionID, req.SubscriptionID, req.Count, req.Sequence); err != nil {
		logger.Error("failed to ack stream", "error", err)
	}
}

func (p *Pool) handleStreamUnsubscribe(ctx context.Context, executionID string, params json.RawMessage, logger *slog.Logger) {
	var req adapter.StreamUnsubscribeParams
	if err := json.Unmarshal(params, &req); err != nil {
		logger.Error("failed to parse stream_unsubscribe message", "error", err)
		return
	}

	if err := p.handler.StreamUnsubscribe(ctx, req.ExecutionID, req.SubscriptionID); err != nil {
		logger.Error("failed to unsubscribe from stream", "error", err)
	}
}

func (p *Pool) handleRequest(ctx context.Context, exec *adapter.Executor, method string, id int, params json.RawMessage, logger *slog.Logger) {
	var result any
	var errInfo *adapter.ErrorInfo

	switch method {
	case "submit_execution":
		var req adapter.SubmitExecutionParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		submitResult, err := p.handler.SubmitExecution(ctx, &req)
		if err != nil {
			errInfo = &adapter.ErrorInfo{Code: "submit_error", Message: err.Error()}
		} else {
			result = submitResult
		}

	case "select":
		var req adapter.SelectParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		resolved, err := p.handler.Select(ctx, &req)
		if err != nil {
			errInfo = &adapter.ErrorInfo{Code: "select_error", Message: err.Error()}
		} else if resolved != nil {
			out := map[string]any{"status": resolved.Status}
			if resolved.Winner != nil {
				out["winner"] = *resolved.Winner
			}
			if resolved.Value != nil {
				out["value"] = resolved.Value
			}
			if resolved.Error != nil {
				out["error"] = resolved.Error
			}
			result = out
		}

	case "stream_register":
		var req adapter.StreamRegisterParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		registered, err := p.handler.StreamRegister(ctx, req.ExecutionID, req.Position, req.Buffer, req.TimeoutMs)
		if err != nil {
			errInfo = &adapter.ErrorInfo{Code: "stream_register_error", Message: err.Error()}
		} else {
			// The idle timer is keyed by the engine-allocated index, which
			// is what the adapter's appends and closes carry from here on.
			// It's per execution: a resumed stream's timer starts afresh
			// with the resuming execution, and a suspension doesn't count
			// against it.
			if req.TimeoutMs != nil {
				p.streamTimers.Register(streamKey{req.ExecutionID, registered.Index}, *req.TimeoutMs)
			}
			result = map[string]any{
				"id":    registered.ID,
				"index": registered.Index,
				"head":  registered.Head,
			}
		}

	case "persist_asset":
		var req adapter.PersistAssetParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		assetResult, err := p.handler.PersistAsset(ctx, req.ExecutionID, req.Paths, req.Metadata, req.Entries)
		if err != nil {
			errInfo = &adapter.ErrorInfo{Code: "persist_error", Message: err.Error()}
		} else {
			result = assetResult
		}

	case "get_asset":
		var req adapter.GetAssetParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		entries, err := p.handler.GetAsset(ctx, req.ExecutionID, req.AssetID)
		if err != nil {
			errInfo = &adapter.ErrorInfo{Code: "get_asset_error", Message: err.Error()}
		} else {
			result = map[string]any{"entries": entries}
		}

	case "catalog_publish":
		var req adapter.CatalogPublishParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		number, err := p.handler.CatalogPublish(ctx, req.ExecutionID, req.Path, req.Value)
		if err != nil {
			errInfo = requestErrorInfo(err, "catalog_error")
		} else {
			result = map[string]any{"number": number}
		}

	case "catalog_get":
		var req adapter.CatalogGetParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		version, err := p.handler.CatalogGet(ctx, req.ExecutionID, req.Path, req.Number)
		if err != nil {
			errInfo = requestErrorInfo(err, "catalog_error")
		} else {
			// A nil version is a real answer — nothing at the path yet —
			// and reaches the adapter as JSON null.
			result = map[string]any{"version": version}
		}

	case "download_blob":
		var req adapter.DownloadBlobParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		if err := p.handler.DownloadBlob(ctx, req.ExecutionID, req.BlobKey, req.TargetPath, req.Offset, req.Length); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "download_error", Message: err.Error()}
		} else {
			result = map[string]any{}
		}

	case "upload_blob":
		var req adapter.UploadBlobParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		blobKey, err := p.handler.UploadBlob(ctx, req.ExecutionID, req.SourcePath)
		if err != nil {
			errInfo = &adapter.ErrorInfo{Code: "upload_error", Message: err.Error()}
		} else {
			result = map[string]any{"blob_key": blobKey}
		}

	case "flush":
		var req adapter.FlushParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		// Everything the adapter can have buffered, not just checkpoints —
		// `cf.flush()` is documented as a boundary for all of it.
		if err := p.handler.FlushBuffers(ctx, req.ExecutionID); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "flush_error", Message: err.Error()}
		} else {
			result = map[string]any{}
		}

	case "suspend":
		var req adapter.SuspendParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		// The successor may be scheduled the moment the engine records the
		// suspension, so anything still buffered has to land first — otherwise
		// it resumes from a stale checkpoint.
		p.flushCheckpoints(ctx, req.ExecutionID, "suspend", logger)
		if err := p.handler.Suspend(ctx, req.ExecutionID, req.ExecuteAfter, req.StreamWait, req.CatalogWait); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "suspend_error", Message: err.Error()}
		} else {
			result = map[string]any{}
		}

	case "cancel":
		var req adapter.CancelParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		if err := p.handler.Cancel(ctx, req.ExecutionID, req.Handles); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "cancel_error", Message: err.Error()}
		} else {
			result = map[string]any{}
		}

	case "submit_input":
		var req adapter.SubmitInputParams
		if err := json.Unmarshal(params, &req); err != nil {
			errInfo = &adapter.ErrorInfo{Code: "parse_error", Message: err.Error()}
			break
		}
		inputID, err := p.handler.SubmitInput(ctx, &req)
		if err != nil {
			errInfo = &adapter.ErrorInfo{Code: "input_error", Message: err.Error()}
		} else {
			result = map[string]any{"input_id": inputID}
		}

	}

	// If the context was cancelled (e.g., execution timed out), don't
	// bother sending a response — the executor is being killed.
	if ctx.Err() != nil {
		return
	}
	if err := exec.SendResponse(id, result, errInfo); err != nil {
		if errors.Is(err, adapter.ErrExecutorClosed) {
			// The process is already gone — typically the engine aborted
			// the execution after a select suspended, and its null reply
			// raced the abort — so nobody is waiting for this response.
			logger.Debug("response dropped, executor closed", "method", method, "id", id)
		} else {
			logger.Error("failed to send response", "error", err, "method", method, "id", id)
		}
	}
}

// requestErrorInfo turns a handler error into the response's error info,
// keeping an engine-assigned code when there is one so the adapter can act
// on it rather than parse the message.
func requestErrorInfo(err error, fallback string) *adapter.ErrorInfo {
	var reqErr *adapter.RequestError
	if errors.As(err, &reqErr) {
		return &adapter.ErrorInfo{Code: reqErr.Code, Message: reqErr.Error()}
	}
	return &adapter.ErrorInfo{Code: fallback, Message: err.Error()}
}

// Abort terminates an execution by killing its executor process.
func (p *Pool) Abort(executionID string) error {
	p.mu.Lock()
	exec, ok := p.busy[executionID]
	if ok {
		p.aborted[executionID] = true
	} else if _, preparing := p.preparing[executionID]; preparing {
		p.preparing[executionID] = true
	}
	p.mu.Unlock()

	if !ok {
		return nil
	}

	_ = exec.Close()
	return nil
}

// PushToExecutor forwards an engine-originated notification to the adapter
// process handling the given execution: stream_items, stream_closed and
// stream_demand, and the pool's own stream_force_close. Silently
// no-ops if the execution isn't active — a late push after the adapter exited
// isn't an error condition.
func (p *Pool) PushToExecutor(executionID, method string, params any) error {
	p.mu.Lock()
	exec, ok := p.busy[executionID]
	p.mu.Unlock()

	if !ok {
		return nil
	}

	return exec.Send(map[string]any{
		"method": method,
		"params": params,
	})
}

// Drain marks the pool as draining (stops spawning warm executors),
// closes any existing warm executors, and waits up to timeout for
// in-flight executions to finish on their own. A timeout of 0 means
// wait indefinitely (until ctx is cancelled). Execute calls still
// succeed during drain — late-arriving assignments (from the race
// window between signalling the engine and the engine acting on it)
// will start fresh executor processes and run normally. Returns the
// number of executions still running when the drain ended (0 if
// everything finished cleanly). Safe to call multiple times.
//
// The drain aborts early if ctx is cancelled.
//
// Stop must still be called afterwards to tear down anything that
// didn't finish within the timeout and to clean up pool resources.
func (p *Pool) Drain(ctx context.Context, timeout time.Duration) int {
	p.mu.Lock()
	warm := p.warm
	p.warm = nil
	busyCount := len(p.busy) + len(p.preparing)
	p.draining = true
	p.mu.Unlock()

	// Warm executors are idle — close them now.
	for _, exec := range warm {
		_ = exec.Close()
	}

	if busyCount == 0 {
		return 0
	}

	drainCtx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		drainCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	done := make(chan struct{})
	go func() {
		// In this order, as one that's ready is running before it's done
		// being got ready.
		p.preparingWg.Wait()
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return 0
	case <-drainCtx.Done():
		p.mu.Lock()
		remaining := len(p.busy)
		for id := range p.preparing {
			if _, ok := p.busy[id]; !ok {
				remaining++
			}
		}
		p.mu.Unlock()
		return remaining
	}
}

// Stop shuts down the pool. Closes all warm and busy executors and waits for
// running executions to finish.
func (p *Pool) Stop() error {
	p.mu.Lock()
	p.shutdown = true
	warm := p.warm
	p.warm = nil
	busy := make([]*adapter.Executor, 0, len(p.busy))
	for _, exec := range p.busy {
		busy = append(busy, exec)
	}
	p.mu.Unlock()

	p.cancel()

	var lastErr error
	for _, exec := range warm {
		if err := exec.Close(); err != nil {
			lastErr = err
		}
	}
	for _, exec := range busy {
		if err := exec.Close(); err != nil {
			lastErr = err
		}
	}

	p.wg.Wait()

	return lastErr
}

// Size returns the concurrency limit.
func (p *Pool) Size() int {
	return p.concurrency
}
