package workertest

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Engine plays the engine's side of what a worker talks to: the HTTP
// endpoints it uses as it starts and for blobs, logs and metrics, and the
// worker socket. It decides nothing: it records what it's sent, answers
// requests only as told, and sends what the test tells it to.
type Engine struct {
	t      testing.TB
	server *httptest.Server
	// Host is the engine's address, as a worker is configured with it.
	Host string

	mu         sync.Mutex
	sessionID  string
	workspaces map[string]map[string]any
	refusal    *refusal
	greeting   []string
	responders map[string]func(Frame) (any, string)
	conns      []*engineConn
	upgrades   []Upgrade
	frames     []Frame
	cursors    map[string]int
	requests   []HTTPRequest
	blobs      map[string][]byte
	changed    chan struct{}
}

type refusal struct {
	status int
	body   string
}

// Upgrade is a worker's request to open the socket.
type Upgrade struct {
	Query url.Values
	// Session is the session the worker presented.
	Session string
}

// HTTPRequest is a request a worker made of the HTTP endpoints.
type HTTPRequest struct {
	Method        string
	Path          string
	Authorization string
	APIVersion    string
	Body          []byte
}

// Frame is a message a worker sent over the socket.
type Frame struct {
	// Seq orders frames across connections; Conn is which connection,
	// counting from 1.
	Seq     int
	Conn    int
	ID      *int
	Request string
	Params  []any
	Raw     string
}

type engineConn struct {
	ws      *websocket.Conn
	writeMu sync.Mutex
}

// NewEngine starts the stand-in engine. It knows one workspace, "dev",
// with id "W1", and gives out session "S1".
func NewEngine(t testing.TB) *Engine {
	t.Helper()
	e := &Engine{
		t:          t,
		sessionID:  "S1",
		workspaces: map[string]map[string]any{"W1": {"name": "dev", "state": "active"}},
		greeting:   []string{},
		responders: map[string]func(Frame) (any, string){
			"sync": func(Frame) (any, string) { return nil, "" },
			// A checkpoint write is acknowledged, as the engine does.
			"checkpoint_update": func(Frame) (any, string) { return nil, "" },
		},
		cursors: make(map[string]int),
		blobs:   make(map[string][]byte),
		changed: make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/worker", e.serveWorker)
	mux.HandleFunc("/topics/workspaces", e.serveJSON(func([]byte) any {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.workspaces
	}))
	mux.HandleFunc("/api/create_workspace", e.serveJSON(func(body []byte) any {
		var request struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(body, &request)
		e.mu.Lock()
		defer e.mu.Unlock()
		id := fmt.Sprintf("W%d", len(e.workspaces)+1)
		e.workspaces[id] = map[string]any{"name": request.Name, "state": "active"}
		return map[string]any{"id": id}
	}))
	mux.HandleFunc("/api/create_session", e.serveJSON(func([]byte) any {
		e.mu.Lock()
		defer e.mu.Unlock()
		return map[string]any{"sessionId": e.sessionID}
	}))
	mux.HandleFunc("/api/register_manifests", e.serveJSON(func([]byte) any { return map[string]any{} }))
	mux.HandleFunc("/logs", e.serveJSON(func([]byte) any { return map[string]any{} }))
	mux.HandleFunc("/metrics", e.serveJSON(func([]byte) any { return map[string]any{} }))
	mux.HandleFunc("/blobs/", e.serveBlob)
	e.server = httptest.NewServer(mux)
	e.Host = strings.TrimPrefix(e.server.URL, "http://")
	t.Cleanup(e.Stop)
	return e
}

// Stop closes every connection and stops the server.
func (e *Engine) Stop() {
	e.mu.Lock()
	conns := e.conns
	e.mu.Unlock()
	for _, c := range conns {
		_ = c.ws.Close()
	}
	e.server.Close()
}

// SetSession sets the session id create_session gives out.
func (e *Engine) SetSession(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sessionID = id
}

// SetWorkspaces replaces the workspaces the engine knows, by id.
func (e *Engine) SetWorkspaces(workspaces map[string]map[string]any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.workspaces = workspaces
}

// Greet sets the executions the engine lists as the worker's in the
// session message it sends each connection as it opens.
func (e *Engine) Greet(executionIDs ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.greeting = append([]string{}, executionIDs...)
}

// Refuse turns away later connections with the status and an error code.
func (e *Engine) Refuse(status int, code string) {
	body, _ := json.Marshal(map[string]any{"error": code})
	e.RefuseWith(status, string(body))
}

// RefuseWith turns away later connections with the status and body.
func (e *Engine) RefuseWith(status int, body string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.refusal = &refusal{status, body}
}

// Accept lets later connections in again.
func (e *Engine) Accept() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.refusal = nil
}

// OnRequest answers every later request of a kind as the function says:
// with a result, or, when the code it gives isn't empty, with that error.
// A nil function leaves them to the test.
func (e *Engine) OnRequest(request string, respond func(Frame) (result any, errorCode string)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if respond == nil {
		delete(e.responders, request)
	} else {
		e.responders[request] = respond
	}
}

func (e *Engine) serveJSON(respond func(body []byte) any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body := e.record(r)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(respond(body))
	}
}

func (e *Engine) record(r *http.Request) []byte {
	body, _ := io.ReadAll(r.Body)
	e.mu.Lock()
	e.requests = append(e.requests, HTTPRequest{
		Method:        r.Method,
		Path:          r.URL.Path,
		Authorization: r.Header.Get("Authorization"),
		APIVersion:    r.Header.Get("X-API-Version"),
		Body:          body,
	})
	e.notify()
	e.mu.Unlock()
	return body
}

func (e *Engine) serveBlob(w http.ResponseWriter, r *http.Request) {
	body := e.record(r)
	key := strings.TrimPrefix(r.URL.Path, "/blobs/")
	e.mu.Lock()
	content, ok := e.blobs[key]
	if r.Method == http.MethodPut {
		e.blobs[key] = body
	}
	e.mu.Unlock()
	switch r.Method {
	case http.MethodPut:
		w.WriteHeader(http.StatusNoContent)
	case http.MethodHead, http.MethodGet:
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodHead {
			return
		}
		if spec := r.Header.Get("Range"); spec != "" {
			start, end := parseRange(spec, len(content))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(content[start:end])
			return
		}
		_, _ = w.Write(content)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// parseRange reads "bytes=a-b" or "bytes=a-", clamped to the content.
func parseRange(spec string, size int) (int, int) {
	from, to, _ := strings.Cut(strings.TrimPrefix(spec, "bytes="), "-")
	start, _ := strconv.Atoi(from)
	end := size
	if to != "" {
		if n, err := strconv.Atoi(to); err == nil && n+1 < size {
			end = n + 1
		}
	}
	return min(start, size), end
}

// PutBlob stores a blob, as one uploaded earlier.
func (e *Engine) PutBlob(key string, content []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.blobs[key] = content
}

// Blob is a stored blob's content.
func (e *Engine) Blob(key string) ([]byte, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	content, ok := e.blobs[key]
	return content, ok
}

// Requests is every HTTP request made so far to the path.
func (e *Engine) Requests(path string) []HTTPRequest {
	e.mu.Lock()
	defer e.mu.Unlock()
	var matched []HTTPRequest
	for _, r := range e.requests {
		if r.Path == path {
			matched = append(matched, r)
		}
	}
	return matched
}

// WaitRequests waits until n requests have been made to the path, and
// returns them.
func (e *Engine) WaitRequests(t testing.TB, path string, n int) []HTTPRequest {
	t.Helper()
	deadline := time.After(Wait)
	for {
		e.mu.Lock()
		changed := e.changed
		e.mu.Unlock()
		if matched := e.Requests(path); len(matched) >= n {
			return matched
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("expected %d requests to %s, got %d", n, path, len(e.Requests(path)))
		}
	}
}

func (e *Engine) serveWorker(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	refused := e.refusal
	var session string
	for _, protocol := range websocket.Subprotocols(r) {
		if encoded, ok := strings.CutPrefix(protocol, "session."); ok {
			decoded, _ := base64.RawURLEncoding.DecodeString(encoded)
			session = string(decoded)
		}
	}
	e.upgrades = append(e.upgrades, Upgrade{Query: r.URL.Query(), Session: session})
	e.notify()
	e.mu.Unlock()

	if refused != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(refused.status)
		_, _ = w.Write([]byte(refused.body))
		return
	}
	upgrader := websocket.Upgrader{Subprotocols: []string{"v1"}}
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	conn := &engineConn{ws: ws}

	e.mu.Lock()
	e.conns = append(e.conns, conn)
	number := len(e.conns)
	greeting := e.greeting
	sessionID := e.sessionID
	e.notify()
	e.mu.Unlock()

	conn.send([]any{0, sessionID, greeting})
	go e.read(conn, number)
}

func (e *Engine) read(conn *engineConn, number int) {
	for {
		_, data, err := conn.ws.ReadMessage()
		if err != nil {
			return
		}
		var message struct {
			ID      *int   `json:"id"`
			Request string `json:"request"`
			Params  []any  `json:"params"`
		}
		if err := json.Unmarshal(data, &message); err != nil {
			e.t.Errorf("the worker sent a frame that isn't JSON: %s", data)
			continue
		}
		e.mu.Lock()
		frame := Frame{
			Seq:     len(e.frames) + 1,
			Conn:    number,
			ID:      message.ID,
			Request: message.Request,
			Params:  message.Params,
			Raw:     string(data),
		}
		e.frames = append(e.frames, frame)
		respond := e.responders[frame.Request]
		e.notify()
		e.mu.Unlock()
		if respond != nil && frame.ID != nil {
			result, code := respond(frame)
			if code != "" {
				e.ReplyError(frame, code)
			} else {
				e.Reply(frame, result)
			}
		}
	}
}

// notify wakes anything waiting for a change. The lock must be held.
func (e *Engine) notify() {
	close(e.changed)
	e.changed = make(chan struct{})
}

func (c *engineConn) send(message any) {
	data, _ := json.Marshal(message)
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.ws.WriteMessage(websocket.TextMessage, data)
}

func (e *Engine) conn(number int) *engineConn {
	e.mu.Lock()
	defer e.mu.Unlock()
	if number < 1 || number > len(e.conns) {
		return nil
	}
	return e.conns[number-1]
}

func (e *Engine) current() *engineConn {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.conns) == 0 {
		e.t.Fatal("the worker hasn't connected")
	}
	return e.conns[len(e.conns)-1]
}

// Send sends a command over the latest connection.
func (e *Engine) Send(command string, params ...any) {
	if params == nil {
		params = []any{}
	}
	e.current().send([]any{1, map[string]any{"command": command, "params": params}})
}

// SendSession sends a session message over the latest connection.
func (e *Engine) SendSession(executionIDs ...string) {
	e.mu.Lock()
	sessionID := e.sessionID
	e.mu.Unlock()
	e.current().send([]any{0, sessionID, append([]string{}, executionIDs...)})
}

// Reply answers a request with a result.
func (e *Engine) Reply(f Frame, result any) {
	if c := e.conn(f.Conn); c != nil {
		c.send([]any{2, *f.ID, result})
	}
}

// ReplyError answers a request with an error code, and details if given.
func (e *Engine) ReplyError(f Frame, code string, details ...map[string]any) {
	if c := e.conn(f.Conn); c != nil {
		message := []any{3, *f.ID, code}
		if len(details) > 0 {
			message = append(message, details[0])
		}
		c.send(message)
	}
}

// Drop ends the latest connection abruptly, as a network failure would.
func (e *Engine) Drop() {
	_ = e.current().ws.UnderlyingConn().Close()
}

// CloseWith closes the latest connection with a close frame giving the
// reason, as the engine does when it turns a worker away.
func (e *Engine) CloseWith(code int, reason string) {
	c := e.current()
	c.writeMu.Lock()
	_ = c.ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason), time.Now().Add(time.Second))
	c.writeMu.Unlock()
	_ = c.ws.Close()
}

// Connections is how many connections the engine has accepted.
func (e *Engine) Connections() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.conns)
}

// Upgrades is every request to open the socket, accepted or refused.
func (e *Engine) Upgrades() []Upgrade {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]Upgrade(nil), e.upgrades...)
}

// WaitConnections waits until the engine has accepted n connections.
func (e *Engine) WaitConnections(t testing.TB, n int) {
	t.Helper()
	e.waitFor(t, fmt.Sprintf("%d connections", n), func() bool { return len(e.conns) >= n })
}

// WaitUpgrades waits until the worker has asked to connect n times.
func (e *Engine) WaitUpgrades(t testing.TB, n int) {
	t.Helper()
	e.waitFor(t, fmt.Sprintf("%d attempts to connect", n), func() bool { return len(e.upgrades) >= n })
}

func (e *Engine) waitFor(t testing.TB, what string, done func() bool) {
	t.Helper()
	deadline := time.After(Wait)
	for {
		e.mu.Lock()
		ok := done()
		changed := e.changed
		e.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// Expect waits for the next frame of a kind not already returned by
// Expect, and returns it.
func (e *Engine) Expect(t testing.TB, request string) Frame {
	t.Helper()
	var found Frame
	e.waitFor(t, "a "+request+" frame", func() bool {
		for i := e.cursors[request]; i < len(e.frames); i++ {
			if e.frames[i].Request == request {
				e.cursors[request] = i + 1
				found = e.frames[i]
				return true
			}
		}
		e.cursors[request] = len(e.frames)
		return false
	})
	return found
}

// Frames is every frame of a kind received so far.
func (e *Engine) Frames(request string) []Frame {
	e.mu.Lock()
	defer e.mu.Unlock()
	var matched []Frame
	for _, f := range e.frames {
		if f.Request == request {
			matched = append(matched, f)
		}
	}
	return matched
}

// Mark is the sequence number of the latest frame, for telling what was
// sent after a point.
func (e *Engine) Mark() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.frames)
}

// FramesSince is every frame of a kind received after the mark.
func (e *Engine) FramesSince(mark int, request string) []Frame {
	var matched []Frame
	for _, f := range e.Frames(request) {
		if f.Seq > mark {
			matched = append(matched, f)
		}
	}
	return matched
}
