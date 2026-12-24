package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/version"
	"github.com/gorilla/websocket"
)

// peer is the engine's end of one worker connection.
type peer struct {
	conn     *websocket.Conn
	query    url.Values
	protocol string
	frames   chan map[string]any
}

func (p *peer) send(t *testing.T, message string) {
	t.Helper()
	if err := p.conn.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
		t.Fatal(err)
	}
}

func (p *peer) next(t *testing.T) map[string]any {
	t.Helper()
	select {
	case f := <-p.frames:
		return f
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was sent")
		return nil
	}
}

// connected opens a connection to a stand-in engine, and returns both
// ends, the connection running.
func connected(t *testing.T) (*Connection, *peer) {
	t.Helper()
	peers := make(chan *peer, 1)
	upgrader := websocket.Upgrader{Subprotocols: []string{"v1"}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocols := websocket.Subprotocols(r)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		p := &peer{conn: conn, query: r.URL.Query(), protocol: protocols[0], frames: make(chan map[string]any, 100)}
		peers <- p
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var frame map[string]any
			_ = json.Unmarshal(data, &frame)
			p.frames <- frame
		}
	}))
	t.Cleanup(server.Close)

	c := NewConnection(strings.TrimPrefix(server.URL, "http://"), false, "W1", "S1", nil)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return c, <-peers
}

func TestConnectionPresentsTheSessionAndWorkspace(t *testing.T) {
	previous := version.Version
	version.Version = "0.13.4"
	t.Cleanup(func() { version.Version = previous })

	_, p := connected(t)
	token, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(p.protocol, "session."))
	if string(token) != "S1" {
		t.Errorf("presented %q", p.protocol)
	}
	if p.query.Get("workspaceId") != "W1" || p.query.Get("version") != "0.13" {
		t.Errorf("query: %v", p.query)
	}
}

func TestRequestIsAnsweredByItsID(t *testing.T) {
	c, p := connected(t)
	results := make(chan any, 2)
	go func() {
		result, _ := c.Request(context.Background(), "first", 1)
		results <- result
	}()
	first := p.next(t)
	go func() {
		result, _ := c.Request(context.Background(), "second", "a")
		results <- result
	}()
	second := p.next(t)
	if first["request"] != "first" || second["request"] != "second" || first["id"] == second["id"] {
		t.Fatalf("requests: %v, %v", first, second)
	}

	// Answered out of order, each gets its own.
	p.send(t, `[2, `+jsonOf(second["id"])+`, "two"]`)
	if got := <-results; got != "two" {
		t.Fatalf("got %v", got)
	}
	p.send(t, `[2, `+jsonOf(first["id"])+`, {"n": 1}]`)
	if got := <-results; got.(map[string]any)["n"] != 1.0 {
		t.Fatalf("got %v", got)
	}
}

func TestRefusedRequestSaysWhy(t *testing.T) {
	c, p := connected(t)
	errs := make(chan error, 1)
	go func() {
		_, err := c.Request(context.Background(), "submit")
		errs <- err
	}()
	f := p.next(t)
	p.send(t, `[3, `+jsonOf(f["id"])+`, "limit_exceeded", {"limit": "runSteps", "max": 3}]`)
	if err := <-errs; err == nil || err.Error() != "engine error: limit_exceeded (limit: runSteps, max: 3)" {
		t.Fatalf("got %v", err)
	}
}

func TestNotificationHasNoID(t *testing.T) {
	c, p := connected(t)
	if err := c.Notify("put_result", "E1", []any{"raw", 1, []any{}}); err != nil {
		t.Fatal(err)
	}
	f := p.next(t)
	if _, ok := f["id"]; ok || f["request"] != "put_result" || jsonOf(f["params"]) != `["E1",["raw",1,[]]]` {
		t.Fatalf("notification: %v", f)
	}
}

// More than can be queued waits to be, and stops waiting if the connection goes.
func TestNotificationsWaitTheirTurnUntilTheConnectionGoes(t *testing.T) {
	c, p := connected(t)
	for n := range 500 {
		if err := c.Notify("n", n); err != nil {
			t.Fatal(err)
		}
	}
	for n := range 500 {
		if f := p.next(t); jsonOf(f["params"]) != "["+jsonOf(n)+"]" {
			t.Fatalf("expected %d, got %v", n, f)
		}
	}
	_ = c.Close()
	if err := c.Notify("n"); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v", err)
	}
	if _, err := c.Request(context.Background(), "r"); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v", err)
	}
}

func TestCommandsAndSessionsReachTheirHandlers(t *testing.T) {
	c, p := connected(t)
	commands := make(chan []any, 1)
	sessions := make(chan []string, 1)
	c.RegisterHandler("execute", func(params []any) error {
		commands <- params
		return nil
	})
	c.SetOnSession(func(ids []string) { sessions <- ids })

	p.send(t, `[1, {"command": "unknown", "params": []}]`)
	p.send(t, `[0, "S1", ["E1", "E2"]]`)
	p.send(t, `[1, {"command": "execute", "params": ["E1", "m", "t"]}]`)
	if ids := <-sessions; strings.Join(ids, ",") != "E1,E2" {
		t.Errorf("session: %v", ids)
	}
	if params := <-commands; jsonOf(params) != `["E1","m","t"]` {
		t.Errorf("command: %v", params)
	}
}

// Requests waiting when the connection goes are told it's lost, so the
// caller can ask again on the next one.
func TestLosingTheConnectionFailsWaitingRequests(t *testing.T) {
	c, p := connected(t)
	errs := make(chan error, 1)
	go func() {
		_, err := c.Request(context.Background(), "select")
		errs <- err
	}()
	p.next(t)
	_ = p.conn.Close()
	if err := <-errs; !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v", err)
	}
	if c.IsConnected() {
		t.Error("expected the connection to know it's lost")
	}
}

func TestClosingFailsWaitingRequests(t *testing.T) {
	c, p := connected(t)
	errs := make(chan error, 1)
	go func() {
		_, err := c.Request(context.Background(), "select")
		errs <- err
	}()
	p.next(t)
	_ = c.Close()
	if err := <-errs; !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v", err)
	}
}

func TestRequestGivesUpWithItsContext(t *testing.T) {
	c, p := connected(t)
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() {
		_, err := c.Request(ctx, "select")
		errs <- err
	}()
	p.next(t)
	cancel()
	if err := <-errs; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestMalformedEngineMessagesAreRejected(t *testing.T) {
	for _, message := range []string{
		`not json`,
		`[0]`,
		`[9, 1]`,
		`[2, 1]`,
		`[3, 1]`,
		`[0, 5]`,
		`[1, "x"]`,
	} {
		if _, _, err := ParseEngineMessage([]byte(message)); err == nil {
			t.Errorf("expected %s to be rejected", message)
		}
	}
}

func jsonOf(v any) string {
	data, _ := json.Marshal(v)
	return string(data)
}
