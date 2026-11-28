package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"sync"
	"time"

	"github.com/bitroot/coflux/cli/internal/version"
	"github.com/gorilla/websocket"
)

// ErrConnectionLost is a sentinel error for lost or closed connections.
var ErrConnectionLost = errors.New("connection lost")

const (
	// Timeouts
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = (pongWait * 9) / 10
)

// RefusedError is the engine turning a connection away, rather than failing
// to answer: the project is suspended, say. Trying again straight away gets
// the same answer.
type RefusedError struct {
	StatusCode int
	// The engine's error code, or empty if it didn't give one.
	Code string
}

func (e *RefusedError) Error() string {
	return "connection refused by the engine: " + e.Reason()
}

// Reason is the engine's error code, or the status if it gave none.
func (e *RefusedError) Reason() string {
	if e.Code != "" {
		return e.Code
	}
	return fmt.Sprintf("HTTP %d", e.StatusCode)
}

func refusedError(statusCode int, body []byte) *RefusedError {
	var parsed struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(body, &parsed)
	return &RefusedError{StatusCode: statusCode, Code: parsed.Error}
}

// Callbacks holds success/error callbacks for a request
type Callbacks struct {
	OnSuccess func(result any)
	OnError   func(err any)
}

// Connection manages a WebSocket connection to the engine
type Connection struct {
	host      string
	secure    bool
	workspace string
	sessionID string
	logger    *slog.Logger

	mu        sync.Mutex
	conn      *websocket.Conn
	connected bool
	lastID    int
	requests  map[int]Callbacks
	handlers  map[string]func(params []any) error

	// Callbacks
	onSession func(executionIDs []string)

	// Channels
	sendCh      chan any
	recvCh      chan engineMessage
	doneCh      chan struct{}
	reconnectCh chan struct{}
}

type engineMessage struct {
	msgType int
	payload any
	err     error
}

// NewConnection creates a new connection to the engine
func NewConnection(host string, secure bool, workspace, sessionID string, logger *slog.Logger) *Connection {
	if logger == nil {
		logger = slog.Default()
	}
	return &Connection{
		host:        host,
		secure:      secure,
		workspace:   workspace,
		sessionID:   sessionID,
		logger:      logger,
		requests:    make(map[int]Callbacks),
		handlers:    make(map[string]func(params []any) error),
		sendCh:      make(chan any, 100),
		recvCh:      make(chan engineMessage, 100),
		doneCh:      make(chan struct{}),
		reconnectCh: make(chan struct{}, 1),
	}
}

// SetOnSession registers a callback for when a session message is received
func (c *Connection) SetOnSession(handler func(executionIDs []string)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onSession = handler
}

// RegisterHandler registers a handler for a command from the engine
func (c *Connection) RegisterHandler(command string, handler func(params []any) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[command] = handler
}

// Connect establishes the WebSocket connection
func (c *Connection) Connect(ctx context.Context) error {
	scheme := "ws"
	if c.secure {
		scheme = "wss"
	}

	params := url.Values{}
	params.Set("workspaceId", c.workspace)
	if apiVersion := version.APIVersion(); apiVersion != "dev" {
		params.Set("version", apiVersion)
	}

	u := url.URL{
		Scheme:   scheme,
		Host:     c.host,
		Path:     "/worker",
		RawQuery: params.Encode(),
	}

	// Build subprotocols for authentication
	encodedToken := base64.RawURLEncoding.EncodeToString([]byte(c.sessionID))
	subprotocols := []string{fmt.Sprintf("session.%s", encodedToken), "v1"}

	dialer := websocket.Dialer{
		Subprotocols: subprotocols,
	}

	c.logger.Debug("connecting to the engine", "url", u.String())

	conn, resp, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		if resp != nil {
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if mismatchErr := checkVersionMismatch(resp.StatusCode, body); mismatchErr != nil {
				return mismatchErr
			}
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				return refusedError(resp.StatusCode, body)
			}
		}
		return fmt.Errorf("failed to connect: %w", err)
	}

	c.mu.Lock()
	c.conn = conn
	c.connected = true
	c.mu.Unlock()

	c.logger.Debug("connected to the engine")

	return nil
}

// Run starts the connection read/write loops
func (c *Connection) Run(ctx context.Context) error {
	// Start read/write goroutines
	go c.readLoop(ctx)
	go c.writeLoop(ctx)

	// Main loop: handle received messages and reconnection
	for {
		select {
		case <-ctx.Done():
			// Close connection to unblock readLoop
			c.mu.Lock()
			if c.conn != nil {
				_ = c.conn.Close()
				c.conn = nil
			}
			c.connected = false
			c.mu.Unlock()
			return ctx.Err()

		case <-c.doneCh:
			return nil

		case msg := <-c.recvCh:
			if msg.err != nil {
				c.logger.Error("receive error", "error", msg.err)
				// Mark as disconnected and fail pending requests
				c.failPendingRequests(msg.err)
				return msg.err
			}
			if err := c.handleMessage(msg.msgType, msg.payload); err != nil {
				c.logger.Error("failed to handle message", "error", err)
			}
		}
	}
}

func (c *Connection) readLoop(ctx context.Context) {
	for {
		c.mu.Lock()
		conn := c.conn
		c.mu.Unlock()

		if conn == nil {
			return
		}

		_, message, err := conn.ReadMessage()
		if err != nil {
			select {
			case c.recvCh <- engineMessage{err: err}:
			case <-ctx.Done():
			}
			return
		}

		msgType, payload, err := ParseEngineMessage(message)
		if err != nil {
			c.logger.Error("failed to parse message", "error", err)
			continue
		}

		select {
		case c.recvCh <- engineMessage{msgType: msgType, payload: payload}:
		case <-ctx.Done():
			return
		}
	}
}

func (c *Connection) writeLoop(ctx context.Context) {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case rawMsg := <-c.sendCh:
			c.mu.Lock()
			conn := c.conn
			c.mu.Unlock()

			if conn == nil {
				continue
			}

			// Unwrap callback wrapper if present
			var msg any
			var onSent func()
			if wrapped, ok := rawMsg.(sendWithCallback); ok {
				msg = wrapped.msg
				onSent = wrapped.onSent
			} else {
				msg = rawMsg
			}

			data, err := json.Marshal(msg)
			if err != nil {
				c.logger.Error("failed to marshal message", "error", err)
				continue
			}

			conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				c.logger.Error("failed to write message", "error", err)
				return
			}

			if onSent != nil {
				onSent()
			}

		case <-ticker.C:
			c.mu.Lock()
			conn := c.conn
			c.mu.Unlock()

			if conn == nil {
				continue
			}

			conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (c *Connection) handleMessage(msgType int, payload any) error {
	switch msgType {
	case MsgTypeSession:
		session, ok := payload.(SessionMessage)
		if !ok {
			return fmt.Errorf("invalid session message type")
		}
		c.logger.Debug("received session", "session_id", session.SessionID, "execution_ids", len(session.ExecutionIDs))
		c.mu.Lock()
		handler := c.onSession
		c.mu.Unlock()
		if handler != nil {
			handler(session.ExecutionIDs)
		}
		return nil

	case MsgTypeCommand:
		cmd, ok := payload.(CommandMessage)
		if !ok {
			return fmt.Errorf("invalid command type")
		}
		c.mu.Lock()
		handler, exists := c.handlers[cmd.Command]
		c.mu.Unlock()
		if !exists {
			return fmt.Errorf("unknown command: %s", cmd.Command)
		}
		return handler(cmd.Params)

	case MsgTypeSuccess:
		resp, ok := payload.(SuccessResponse)
		if !ok {
			return fmt.Errorf("invalid success response type")
		}
		c.mu.Lock()
		cb, exists := c.requests[resp.RequestID]
		if exists {
			delete(c.requests, resp.RequestID)
		}
		c.mu.Unlock()
		if exists && cb.OnSuccess != nil {
			cb.OnSuccess(resp.Result)
		}
		return nil

	case MsgTypeError:
		resp, ok := payload.(ErrorResponse)
		if !ok {
			return fmt.Errorf("invalid error response type")
		}
		c.mu.Lock()
		cb, exists := c.requests[resp.RequestID]
		if exists {
			delete(c.requests, resp.RequestID)
		}
		c.mu.Unlock()
		if exists && cb.OnError != nil {
			cb.OnError(resp.describe())
		}
		return nil

	default:
		return fmt.Errorf("unknown message type: %d", msgType)
	}
}

// Notify sends a notification to the engine (no response expected)
func (c *Connection) Notify(request string, params ...any) error {
	req := Request{
		Request: request,
		Params:  params,
	}

	select {
	case c.sendCh <- req:
		return nil
	default:
		return fmt.Errorf("send queue full")
	}
}

// sendWithCallback wraps a message with an onSent callback
type sendWithCallback struct {
	msg    any
	onSent func()
}

// NotifyWithCallback sends a notification and calls onSent after the message
// has been written to the WebSocket. If the write fails or the connection is
// nil, onSent is NOT called.
func (c *Connection) NotifyWithCallback(onSent func(), request string, params ...any) error {
	req := Request{
		Request: request,
		Params:  params,
	}

	wrapped := sendWithCallback{msg: req, onSent: onSent}
	select {
	case c.sendCh <- wrapped:
		return nil
	default:
		return fmt.Errorf("send queue full")
	}
}

// Request sends a request to the engine and waits for a response
func (c *Connection) Request(ctx context.Context, request string, params ...any) (any, error) {
	c.mu.Lock()
	c.lastID++
	id := c.lastID
	c.mu.Unlock()

	resultCh := make(chan any, 1)
	errCh := make(chan any, 1)

	callbacks := Callbacks{
		OnSuccess: func(result any) {
			resultCh <- result
		},
		OnError: func(err any) {
			errCh <- err
		},
	}

	c.mu.Lock()
	c.requests[id] = callbacks
	c.mu.Unlock()

	req := Request{
		Request: request,
		Params:  params,
		ID:      &id,
	}

	select {
	case c.sendCh <- req:
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.requests, id)
		c.mu.Unlock()
		return nil, ctx.Err()
	}

	select {
	case result := <-resultCh:
		return result, nil
	case err := <-errCh:
		if e, ok := err.(error); ok {
			return nil, fmt.Errorf("engine error: %w", e)
		}
		return nil, fmt.Errorf("engine error: %v", err)
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.requests, id)
		c.mu.Unlock()
		return nil, ctx.Err()
	}
}

// Close closes the connection and fails all pending requests
func (c *Connection) Close() error {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.connected = false

	// Fail all pending requests
	pendingRequests := c.requests
	c.requests = make(map[int]Callbacks)
	c.mu.Unlock()

	// Close the underlying connection
	var closeErr error
	if conn != nil {
		closeErr = conn.Close()
	}

	// Notify all pending requests of the failure
	for _, cb := range pendingRequests {
		if cb.OnError != nil {
			cb.OnError(ErrConnectionLost)
		}
	}

	select {
	case c.doneCh <- struct{}{}:
	default:
	}

	return closeErr
}

// IsConnected returns whether the connection is active
func (c *Connection) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// failPendingRequests marks connection as disconnected and fails all pending requests
func (c *Connection) failPendingRequests(err error) {
	c.mu.Lock()
	c.connected = false
	pendingRequests := c.requests
	c.requests = make(map[int]Callbacks)
	c.mu.Unlock()

	for _, cb := range pendingRequests {
		if cb.OnError != nil {
			cb.OnError(ErrConnectionLost)
		}
	}
}
