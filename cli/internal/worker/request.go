package worker

import (
	"context"
	"errors"

	"github.com/bitroot/coflux/cli/internal/api"
)

// errEnded is given to whatever an execution was still asking once it's over.
var errEnded = errors.New("the execution has ended")

// request asks the engine something for an execution. If the connection is lost
// before the answer comes, or there isn't one, it asks (again) on the next. The
// engine may have acted on it the first time, so it has to be something that
// can be repeated: anything that wouldn't be otherwise has a key (see
// requestKey), by which the engine knows it.
func (w *Worker) request(ctx context.Context, executionID, request string, params ...any) (any, error) {
	for {
		conn, err := w.waitUntilReady(ctx)
		if err != nil {
			return nil, err
		}
		// It may have ended while there was no connection. The engine closes
		// the connection of a worker that asks for one that isn't running.
		w.mu.RLock()
		state, ok := w.executions[executionID]
		ended := !ok || state.pendingTerminated
		w.mu.RUnlock()
		if ended {
			return nil, errEnded
		}
		result, err := conn.Request(ctx, request, params...)
		if !errors.Is(err, api.ErrConnectionLost) {
			return result, err
		}
		w.notReady(conn)
		w.logger.Debug("connection lost, will ask again on reconnect", "request", request, "execution_id", executionID)
	}
}

// requestKey is what the engine knows a request by if it's sent again. It has
// to be unique among those of an execution, which are all from one worker.
func (w *Worker) requestKey() int64 {
	return w.lastRequestKey.Add(1)
}

// waitUntilReady waits for a connection on which the engine has said what's
// still running, and been sent what was kept from before it.
func (w *Worker) waitUntilReady(ctx context.Context) (*api.Connection, error) {
	for {
		w.connMu.RLock()
		conn, ch := w.ready, w.readyCh
		w.connMu.RUnlock()
		if conn != nil {
			return conn, nil
		}
		select {
		case <-ch:
		case <-w.stopped:
			return nil, ErrNotConnected
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// setReady lets things be asked on a connection, if it's still the current one.
func (w *Worker) setReady(conn *api.Connection) {
	w.connMu.Lock()
	defer w.connMu.Unlock()
	if w.conn != conn {
		return
	}
	w.ready = conn
	close(w.readyCh)
	w.readyCh = make(chan struct{})
}

// notReady stops things being asked on a connection that's been lost, which
// whoever was asking can find out first.
func (w *Worker) notReady(conn *api.Connection) {
	w.connMu.Lock()
	defer w.connMu.Unlock()
	if w.ready == conn {
		w.ready = nil
	}
}
