package log

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/gorilla/websocket"
)

// LogEntry represents a log entry returned from the engine
type LogEntry struct {
	ExecutionID string         `json:"executionId"`
	WorkspaceID string         `json:"workspaceId"`
	Timestamp   int64          `json:"timestamp"`
	Level       int            `json:"level"`
	Template    string         `json:"template"`
	Values      map[string]any `json:"values"`
}

// QueryResult holds the result of a log query
type QueryResult struct {
	Logs   []LogEntry `json:"logs"`
	Cursor string     `json:"cursor"`
}

// Client reads logs from the engine's GET /logs endpoint
type Client struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewClient creates a new log reader client.
// baseURL should be the full URL to the /logs endpoint (e.g. "http://host:port/logs").
func NewClient(baseURL string, token string) *Client {
	return &Client{
		baseURL: baseURL,
		token:   token,
		client:  &http.Client{Timeout: 30 * time.Second},
	}
}

// Query fetches logs for a run (one-shot JSON mode)
func (c *Client) Query(ctx context.Context, params url.Values) (*QueryResult, error) {
	reqURL := c.baseURL + "?" + params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	var result QueryResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}
	return &result, nil
}

// What a tail's socket sends, as the first item of each frame: a page of the
// run's history, with whether there's another to ask for, or what's arrived
// since the tail was opened.
const (
	frameHistory = 0
	frameLive    = 1
)

// What asks for the next page of history.
const nextPage = "next"

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = (pongWait * 9) / 10
)

// Stream tails a run's logs over a WebSocket, and calls callback for each batch
// of entries: the run's history first, a page at a time, and then whatever
// arrives. It blocks until the context is cancelled or an error occurs.
func (c *Client) Stream(ctx context.Context, params url.Values, callback func([]LogEntry) error) error {
	u, err := url.Parse(c.baseURL)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	if u.Scheme == "https" {
		u.Scheme = "wss"
	} else {
		u.Scheme = "ws"
	}
	u.RawQuery = params.Encode()

	// The token is offered as a subprotocol, as it is by a browser, which
	// can't set a socket's headers.
	subprotocols := []string{"v1"}
	if c.token != "" {
		encoded := base64.RawURLEncoding.EncodeToString([]byte(c.token))
		subprotocols = []string{"bearer." + encoded, "v1"}
	}
	dialer := websocket.Dialer{Subprotocols: subprotocols}
	conn, resp, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
			return fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		return fmt.Errorf("request failed: %w", err)
	}
	defer func() { _ = conn.Close() }()

	// Pings show the connection is still there, and closing it is what
	// unblocks the read when the context is cancelled.
	done := make(chan struct{})
	defer close(done)
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})
	go func() {
		ticker := time.NewTicker(pingPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				_ = conn.Close()
				return
			case <-done:
				return
			case <-ticker.C:
				_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait))
			}
		}
	}()

	// What arrives while the history is still coming is kept until it's all
	// here, so that it's shown after it.
	history := true
	var held []LogEntry
	for {
		_ = conn.SetReadDeadline(time.Now().Add(pongWait))
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil || websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				return nil
			}
			return fmt.Errorf("stream read error: %w", err)
		}

		var frame []json.RawMessage
		var kind int
		var entries []LogEntry
		if json.Unmarshal(data, &frame) != nil || len(frame) < 2 ||
			json.Unmarshal(frame[0], &kind) != nil || json.Unmarshal(frame[1], &entries) != nil {
			continue
		}

		var batches [][]LogEntry
		more := false
		switch kind {
		case frameLive:
			if history {
				held = append(held, entries...)
			} else {
				batches = [][]LogEntry{entries}
			}
		case frameHistory:
			if len(frame) > 2 {
				_ = json.Unmarshal(frame[2], &more)
			}
			batches = [][]LogEntry{entries}
			if !more {
				history = false
				batches = append(batches, held)
				held = nil
			}
		}
		for _, batch := range batches {
			if len(batch) > 0 {
				if err := callback(batch); err != nil {
					return err
				}
			}
		}
		// Only asked for once the last has been dealt with.
		if more {
			if err := conn.WriteMessage(websocket.TextMessage, []byte(nextPage)); err != nil {
				return fmt.Errorf("stream write error: %w", err)
			}
		}
	}
}

// LevelName returns a human-readable name for a log level integer.
// 0=debug, 1=stdout, 2=info, 3=stderr, 4=warning, 5=error
func LevelName(level int) string {
	switch level {
	case 0:
		return "DEBUG"
	case 1:
		return "STDOUT"
	case 2:
		return "INFO"
	case 3:
		return "STDERR"
	case 4:
		return "WARN"
	case 5:
		return "ERROR"
	default:
		return fmt.Sprintf("L%d", level)
	}
}
