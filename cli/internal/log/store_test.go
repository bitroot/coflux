package log

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// logServer records each batch of messages posted to it, failing while
// told to.
type logServer struct {
	mu      sync.Mutex
	batches [][]map[string]any
	auth    []string
	fail    bool
	changed chan struct{}
}

func startLogServer(t *testing.T) (*logServer, string) {
	t.Helper()
	s := &logServer{changed: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var body struct {
			Messages []map[string]any `json:"messages"`
		}
		_ = json.Unmarshal(data, &body)
		s.batches = append(s.batches, body.Messages)
		s.auth = append(s.auth, r.Header.Get("Authorization"))
		close(s.changed)
		s.changed = make(chan struct{})
	}))
	t.Cleanup(server.Close)
	return s, server.URL
}

func (s *logServer) received() [][]map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]map[string]any(nil), s.batches...)
}

func (s *logServer) wait(t *testing.T, n int) [][]map[string]any {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		s.mu.Lock()
		got, changed := len(s.batches), s.changed
		s.mu.Unlock()
		if got >= n {
			return s.received()
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("expected %d batches, got %d", n, got)
		}
	}
}

func entry(template string) Entry {
	return Entry{RunID: "R1", ExecutionID: "R1:1:1", WorkspaceID: "W1", Timestamp: 5, Level: 2, Template: &template}
}

// Entries go as one batch once there are enough of them, without waiting
// for the interval.
func TestFullBatchIsSentAtOnce(t *testing.T) {
	server, url := startLogServer(t)
	store := NewHTTPStore(url, "token", 2, time.Hour, nil)
	t.Cleanup(func() { _ = store.Close() })

	_ = store.Log(entry("a"))
	_ = store.Log(entry("b"))
	batches := server.wait(t, 1)
	if len(batches[0]) != 2 {
		t.Fatalf("expected both entries in one batch, got %v", batches)
	}
	want := map[string]any{"runId": "R1", "executionId": "R1:1:1", "workspaceId": "W1", "timestamp": 5.0, "level": 2.0, "template": "a", "values": map[string]any{}}
	if got := batches[0][0]; !equalJSON(got, want) {
		t.Errorf("entry: %v", got)
	}
	server.mu.Lock()
	auth := server.auth[0]
	server.mu.Unlock()
	if auth != "Bearer token" {
		t.Errorf("sent %q", auth)
	}
}

// Fewer go once the interval has passed.
func TestPartBatchIsSentAfterTheInterval(t *testing.T) {
	server, url := startLogServer(t)
	store := NewHTTPStore(url, "", 100, 5*time.Millisecond, nil)
	t.Cleanup(func() { _ = store.Close() })

	_ = store.Log(entry("a"))
	if batches := server.wait(t, 1); len(batches[0]) != 1 {
		t.Fatalf("got %v", batches)
	}
}

// A batch that couldn't be sent is kept, ahead of anything newer, for the
// next attempt.
func TestFailedBatchIsSentWithTheNext(t *testing.T) {
	server, url := startLogServer(t)
	store := NewHTTPStore(url, "", 100, time.Hour, nil)
	t.Cleanup(func() { _ = store.Close() })

	server.mu.Lock()
	server.fail = true
	server.mu.Unlock()
	_ = store.Log(entry("a"))
	_ = store.Flush()
	server.mu.Lock()
	server.fail = false
	server.mu.Unlock()
	_ = store.Log(entry("b"))
	_ = store.Flush()

	batches := server.received()
	if len(batches) != 1 || len(batches[0]) != 2 || batches[0][0]["template"] != "a" || batches[0][1]["template"] != "b" {
		t.Fatalf("got %v", batches)
	}
}

// A plain message, with no template, is sent as one with no values.
func TestPlainMessageIsSentAsATemplate(t *testing.T) {
	server, url := startLogServer(t)
	store := NewHTTPStore(url, "", 100, time.Hour, nil)
	_ = store.Log(Entry{RunID: "R1", ExecutionID: "R1:1:1", WorkspaceID: "W1", Message: "hello"})
	_ = store.Log(Entry{RunID: "R1", ExecutionID: "R1:1:1", WorkspaceID: "W1", Values: map[string]any{"x": 1}})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	batches := server.received()
	first, second := batches[0][0], batches[0][1]
	if first["template"] != "hello" || len(first["values"].(map[string]any)) != 0 {
		t.Errorf("plain message: %v", first)
	}
	// A timestamp is given to an entry that has none.
	if ts, _ := first["timestamp"].(float64); ts == 0 {
		t.Errorf("expected a timestamp, got %v", first["timestamp"])
	}
	if _, ok := second["template"]; ok || second["values"].(map[string]any)["x"] != 1.0 {
		t.Errorf("valued message: %v", second)
	}
	// Once closed, it takes no more.
	if err := store.Log(entry("late")); err == nil {
		t.Error("expected a closed store to refuse an entry")
	}
	if err := store.Close(); err != nil {
		t.Error("closing twice should be harmless")
	}
}

func TestLevelNames(t *testing.T) {
	for level, want := range map[int]string{0: "DEBUG", 1: "STDOUT", 2: "INFO", 3: "STDERR", 4: "WARN", 5: "ERROR", 9: "L9"} {
		if got := LevelName(level); got != want {
			t.Errorf("LevelName(%d) = %q, want %q", level, got, want)
		}
	}
}

func equalJSON(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}
