package worker

import (
	"context"
	"slices"

	"github.com/bitroot/coflux/cli/internal/api"
)

// What an execution tells the engine can be lost with a connection, without
// the worker hearing of it, so it's kept to be sent again on the next. A
// result, a suspend and a termination are kept until the engine stops listing
// the execution. There's no limit to how much a stream can produce, so its
// messages are only kept until the engine says it's had them: it answers a
// `sync` once it's handled everything sent before it.
//
// The order matters. An item that comes after a later one is never seen by a
// consumer that's already been given that, and nothing's added to a stream once
// the execution has ended. So all of these are sent holding sendMu, and only on
// a connection on which everything from before has been sent again (caughtUp).

// maxUnsynced is how many stream messages an execution can have that the
// engine hasn't said it's had, before the producer has to wait.
const maxUnsynced = 1000

type streamMessage struct {
	number  uint64
	request string
	params  []any
}

// sendStream sends a message about a stream that an execution is producing, or
// keeps it for when there's a connection. If wait is set, and there are already
// as many as can be kept, it waits for there to be room.
func (w *Worker) sendStream(ctx context.Context, executionID string, wait bool, request string, params ...any) error {
	for wait {
		w.mu.RLock()
		state, ok := w.executions[executionID]
		full := ok && len(state.unsynced) >= maxUnsynced
		synced := w.synced
		w.mu.RUnlock()
		if !full {
			break
		}
		select {
		case <-synced:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	w.mu.Lock()
	state, ok := w.executions[executionID]
	if !ok {
		// Already pruned, and so being stopped.
		w.mu.Unlock()
		return nil
	}
	w.lastStreamMessage++
	state.unsynced = append(state.unsynced, streamMessage{w.lastStreamMessage, request, params})
	w.mu.Unlock()

	if w.caughtUp != nil && w.caughtUp.Notify(request, params...) == nil {
		w.sync()
	}
	return nil
}

// sync asks the engine to say when it's had the stream messages sent so far,
// unless it's already being asked: it's asked again after that if there have
// been more. sendMu must be held.
func (w *Worker) sync() {
	if w.syncing {
		return
	}
	w.syncing = true
	conn, last := w.caughtUp, w.lastStreamMessage
	go func() {
		_, err := conn.Request(context.Background(), "sync")

		w.sendMu.Lock()
		defer w.sendMu.Unlock()
		if w.caughtUp != conn {
			return
		}
		w.syncing = false
		if err != nil {
			w.logger.Debug("stream messages weren't confirmed, will send them again on reconnect", "error", err)
			return
		}
		w.mu.Lock()
		for _, state := range w.executions {
			had := 0
			for had < len(state.unsynced) && state.unsynced[had].number <= last {
				had++
			}
			if had > 0 {
				state.unsynced = slices.Clone(state.unsynced[had:])
			}
		}
		w.madeRoom()
		w.mu.Unlock()
		if w.lastStreamMessage > last {
			w.sync()
		}
	}()
}

// madeRoom wakes anything that's waiting to add to a stream. mu must be held.
func (w *Worker) madeRoom() {
	close(w.synced)
	w.synced = make(chan struct{})
}

// catchUp sends everything that's been kept on a new connection, after which
// what comes next can be sent on it as it does. For each execution, that's in
// the order the engine has to have it: its groups, its stream messages, then a
// suspend or result, and then its termination.
func (w *Worker) catchUp(conn *api.Connection) {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()

	w.mu.RLock()
	ids := make([]string, 0, len(w.executions))
	var groups [][]any
	var messages []streamMessage
	for id, state := range w.executions {
		ids = append(ids, id)
		groups = append(groups, state.groups...)
		messages = append(messages, state.unsynced...)
	}
	w.mu.RUnlock()

	w.caughtUp = conn
	w.syncing = false
	for _, params := range groups {
		if conn.Notify("register_group", params...) != nil {
			return
		}
	}
	for _, message := range messages {
		// Failing means that this connection has gone too.
		if conn.Notify(message.request, message.params...) != nil {
			return
		}
	}
	if len(messages) > 0 {
		w.sync()
	}
	for _, id := range ids {
		w.sendSuspend(id)
		w.sendResult(id)
		w.sendTerminated(id)
	}
}

// disconnected stops anything being sent on a connection that's gone.
func (w *Worker) disconnected(conn *api.Connection) {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	if w.caughtUp == conn {
		w.caughtUp = nil
	}
}

// sendSuspend asks for an execution to be suspended, if that's wanted. sendMu
// must be held, as for the others.
func (w *Worker) sendSuspend(executionID string) {
	w.mu.RLock()
	var params []any
	if state, ok := w.executions[executionID]; ok {
		params = state.pendingSuspend
	}
	w.mu.RUnlock()
	if params != nil {
		w.sendKept(executionID, "suspend", params...)
	}
}

// sendResult sends an execution's result, if it has one. The engine ignores
// one it's already had.
func (w *Worker) sendResult(executionID string) {
	w.mu.RLock()
	var request string
	var value any
	var timedOut bool
	if state, ok := w.executions[executionID]; ok {
		request, value, timedOut = state.pendingNotify, state.pendingValue, state.timedOut
	}
	w.mu.RUnlock()
	if request != "" {
		w.sendKept(executionID, request, executionID, value)
	}
	if timedOut {
		w.sendKept(executionID, "put_timeout", executionID, nil)
	}
}

// sendTerminated says that an execution's process has gone, if it has.
func (w *Worker) sendTerminated(executionID string) {
	w.mu.RLock()
	state, ok := w.executions[executionID]
	terminated := ok && state.pendingTerminated
	w.mu.RUnlock()
	if terminated && w.sendKept(executionID, "notify_terminated", []string{executionID}) {
		w.mu.Lock()
		state.terminationQueued = true
		w.mu.Unlock()
	}
}

func (w *Worker) sendKept(executionID, request string, params ...any) bool {
	if w.caughtUp == nil {
		return false
	}
	if err := w.caughtUp.Notify(request, params...); err != nil {
		w.logger.Warn("failed to send, will retry on reconnect", "request", request, "execution_id", executionID, "error", err)
		return false
	}
	return true
}
