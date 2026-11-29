// Package enginetest is a stand-in for the engine's HTTP API, for testing
// what the CLI asks of the engine and what it makes of the answers.
//
// It decides nothing: each route answers with what a test gave it, and
// every request is recorded. Topics are served both as REST snapshots
// (GET /topics/<path>) and over the Topical WebSocket at /topics, where a
// topic given several values sends each in turn, as the engine would send
// updates.
package enginetest

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Response is what a route answers with. A nil Body sends no content.
type Response struct {
	Status int
	Body   any
	Header http.Header
}

// Request is a request the engine received.
type Request struct {
	Method string
	Path   string
	Query  url.Values
	Header http.Header
	Body   []byte
}

// JSON decodes the request's body, or fails the test.
func (r Request) JSON(t testing.TB) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(r.Body, &body); err != nil {
		t.Fatalf("%s %s: body isn't a JSON object: %v (%s)", r.Method, r.Path, err, r.Body)
	}
	return body
}

// Engine is a fake engine, serving canned responses.
type Engine struct {
	t      testing.TB
	server *httptest.Server

	mu       sync.Mutex
	routes   map[string][]Response
	handlers map[string]http.HandlerFunc
	topics   map[string][]any
	blobs    map[string][]byte
	requests []Request
}

// New starts a fake engine, which is stopped when the test ends.
func New(t testing.TB) *Engine {
	e := &Engine{
		t:        t,
		routes:   map[string][]Response{},
		handlers: map[string]http.HandlerFunc{},
		topics:   map[string][]any{},
		blobs:    map[string][]byte{},
	}
	e.server = httptest.NewServer(http.HandlerFunc(e.serve))
	t.Cleanup(e.server.Close)
	return e
}

// Host is the engine's address, as given to the CLI's --host.
func (e *Engine) Host() string {
	return strings.TrimPrefix(e.server.URL, "http://")
}

// Handle sets what a route answers. Given several responses, it gives
// them in turn and then keeps giving the last.
func (e *Engine) Handle(method, path string, responses ...Response) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.routes[method+" "+path] = responses
}

// Reply sets a route to answer 200 with a JSON body.
func (e *Engine) Reply(method, path string, body any) {
	e.Handle(method, path, Response{Status: http.StatusOK, Body: body})
}

// Fail sets a route to answer with an error status and a JSON body.
func (e *Engine) Fail(method, path string, status int, body any) {
	e.Handle(method, path, Response{Status: status, Body: body})
}

// HandleFunc serves a path (any method) with a handler of the test's own,
// for what canned responses can't express, like a log stream.
func (e *Engine) HandleFunc(path string, handler http.HandlerFunc) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handlers[path] = handler
}

// Topic sets a topic's values. A snapshot gives the last of them; a
// subscription is sent each in turn.
func (e *Engine) Topic(path string, values ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.topics[path] = values
}

// Blob stores a blob for the CLI's HTTP blob store to fetch.
func (e *Engine) Blob(key string, content []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.blobs[key] = content
}

// Requests returns every request received, in order.
func (e *Engine) Requests() []Request {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]Request(nil), e.requests...)
}

// Received returns the requests received for a route.
func (e *Engine) Received(method, path string) []Request {
	var matching []Request
	for _, r := range e.Requests() {
		if r.Method == method && r.Path == path {
			matching = append(matching, r)
		}
	}
	return matching
}

// Only returns the one request received for a route, or fails the test.
func (e *Engine) Only(method, path string) Request {
	e.t.Helper()
	matching := e.Received(method, path)
	if len(matching) != 1 {
		e.t.Fatalf("%s %s: got %d requests, want 1 (all: %s)", method, path, len(matching), e.describe())
	}
	return matching[0]
}

func (e *Engine) describe() string {
	var lines []string
	for _, r := range e.Requests() {
		lines = append(lines, r.Method+" "+r.Path)
	}
	return strings.Join(lines, ", ")
}

func (e *Engine) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	e.mu.Lock()
	e.requests = append(e.requests, Request{
		Method: r.Method,
		Path:   r.URL.Path,
		Query:  r.URL.Query(),
		Header: r.Header.Clone(),
		Body:   body,
	})
	handler := e.handlers[r.URL.Path]
	_, routed := e.routes[r.Method+" "+r.URL.Path]
	e.mu.Unlock()

	// A route that's been set wins, so that a topic can be refused, say.
	switch {
	case handler != nil:
		handler(w, r)
	case routed:
		e.serveRoute(w, r.Method+" "+r.URL.Path)
	case r.URL.Path == "/topics":
		e.serveSocket(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/topics/"):
		e.serveTopic(w, strings.TrimPrefix(r.URL.Path, "/topics/"))
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/blobs/"):
		e.serveBlob(w, strings.TrimPrefix(r.URL.Path, "/blobs/"))
	default:
		e.serveRoute(w, r.Method+" "+r.URL.Path)
	}
}

func (e *Engine) serveRoute(w http.ResponseWriter, route string) {
	e.mu.Lock()
	responses := e.routes[route]
	var response Response
	if len(responses) > 0 {
		response = responses[0]
		if len(responses) > 1 {
			e.routes[route] = responses[1:]
		}
	}
	e.mu.Unlock()
	if len(responses) == 0 {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found"})
		return
	}
	for key, values := range response.Header {
		w.Header()[key] = values
	}
	status := response.Status
	if status == 0 {
		status = http.StatusOK
	}
	if response.Body == nil {
		w.WriteHeader(status)
		return
	}
	writeJSON(w, status, response.Body)
}

func (e *Engine) serveTopic(w http.ResponseWriter, path string) {
	e.mu.Lock()
	values := e.topics[path]
	e.mu.Unlock()
	if len(values) == 0 {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found"})
		return
	}
	writeJSON(w, http.StatusOK, values[len(values)-1])
}

func (e *Engine) serveBlob(w http.ResponseWriter, key string) {
	e.mu.Lock()
	content, ok := e.blobs[key]
	e.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_, _ = w.Write(content)
}

// serveSocket speaks enough of the Topical protocol for a client to
// subscribe: each subscription is sent its topic's values as resets, or an
// error for a topic that has none.
func (e *Engine) serveSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"v1"}})
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx := r.Context()
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var message []any
		if json.Unmarshal(data, &message) != nil || len(message) < 3 {
			continue
		}
		// [2, channel, topic, params?] subscribes.
		if opcode, _ := message[0].(float64); opcode != 2 {
			continue
		}
		channel := message[1]
		topic, _ := message[2].(string)
		e.mu.Lock()
		values := e.topics[topic]
		e.mu.Unlock()
		if len(values) == 0 {
			send(ctx, conn, []any{0, channel, "not_found"})
			continue
		}
		go func() {
			for i, value := range values {
				// Apart, as an engine sends changes as they happen: values sent
				// together can reach a client as one, as only the latest matters.
				if i > 0 {
					select {
					case <-ctx.Done():
						return
					case <-time.After(topicInterval):
					}
				}
				send(ctx, conn, []any{2, channel, value})
			}
		}()
	}
}

// topicInterval separates the values a topic is given.
const topicInterval = 50 * time.Millisecond

func send(ctx context.Context, conn *websocket.Conn, message []any) {
	data, _ := json.Marshal(message)
	_ = conn.Write(ctx, websocket.MessageText, data)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// LoadJSON reads a JSON file, as captured from a real engine, or fails the
// test.
func LoadJSON(t testing.TB, path string) any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return value
}
