package metric

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// memoryStore records what reaches it.
type memoryStore struct {
	mu      sync.Mutex
	entries []Entry
	flushes int
	closed  bool
}

func (m *memoryStore) Record(entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append(m.entries, entries...)
	return nil
}

func (m *memoryStore) Flush() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.flushes++
	return nil
}

func (m *memoryStore) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}

func (m *memoryStore) values() []float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var values []float64
	for _, e := range m.entries {
		values = append(values, e.Value)
	}
	return values
}

func point(key string, value float64) []Entry {
	return []Entry{{ExecutionID: "E1", Key: key, Value: value}}
}

// The first point goes at once; later ones within the window are held,
// the last of them winning, until a flush.
func TestThrottleSendsTheFirstPointAndHoldsTheLast(t *testing.T) {
	inner := &memoryStore{}
	throttle := NewThrottle(inner)
	throttle.SetRate("loss", 0.001) // a window far longer than the test
	_ = throttle.Record(point("loss", 1))
	_ = throttle.Record(point("loss", 2))
	_ = throttle.Record(point("loss", 3))
	if got := inner.values(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("expected only the first point, got %v", got)
	}

	if err := throttle.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := inner.values(); len(got) != 2 || got[1] != 3 {
		t.Fatalf("expected the last point on flush, got %v", got)
	}
	if inner.flushes != 1 {
		t.Errorf("expected the inner store flushed, got %d", inner.flushes)
	}
}

func TestThrottleCanBeTurnedOffForAKey(t *testing.T) {
	inner := &memoryStore{}
	throttle := NewThrottle(inner)
	throttle.DisableRate("step")
	for i := range 5 {
		_ = throttle.Record(point("step", float64(i)))
	}
	if got := inner.values(); len(got) != 5 {
		t.Fatalf("expected every point, got %v", got)
	}
}

// Each key, and each execution, has a window of its own.
func TestThrottleKeysAreIndependent(t *testing.T) {
	inner := &memoryStore{}
	throttle := NewThrottle(inner)
	throttle.SetRate("a", 0.001)
	throttle.SetRate("b", 0.001)
	_ = throttle.Record(point("a", 1))
	_ = throttle.Record(point("b", 2))
	_ = throttle.Record([]Entry{{ExecutionID: "E2", Key: "a", Value: 3}})
	if got := inner.values(); len(got) != 3 {
		t.Fatalf("expected each first point, got %v", got)
	}
}

// The held point is sent once its window closes, without a flush.
func TestThrottleSendsTheHeldPointWhenTheWindowCloses(t *testing.T) {
	inner := &memoryStore{}
	throttle := NewThrottle(inner)
	throttle.SetRate("loss", 200) // a 5ms window
	_ = throttle.Record(point("loss", 1))
	_ = throttle.Record(point("loss", 2))
	deadline := time.Now().Add(5 * time.Second)
	for len(inner.values()) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("the held point wasn't sent, got %v", inner.values())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRemovingAnExecutionSendsWhatsHeld(t *testing.T) {
	inner := &memoryStore{}
	throttle := NewThrottle(inner)
	throttle.SetRate("loss", 0.001)
	_ = throttle.Record(point("loss", 1))
	_ = throttle.Record(point("loss", 2))
	throttle.RemoveExecution("E1")
	deadline := time.Now().Add(5 * time.Second)
	for len(inner.values()) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("the held point wasn't sent, got %v", inner.values())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestClosingTheThrottleSendsWhatsHeldAndClosesTheStore(t *testing.T) {
	inner := &memoryStore{}
	throttle := NewThrottle(inner)
	throttle.SetRate("loss", 0.001)
	_ = throttle.Record(point("loss", 1))
	_ = throttle.Record(point("loss", 2))
	if err := throttle.Close(); err != nil {
		t.Fatal(err)
	}
	if got := inner.values(); len(got) != 2 || !inner.closed {
		t.Fatalf("got %v, closed %v", got, inner.closed)
	}
	// After closing, points pass straight through.
	_ = throttle.Record(point("loss", 3))
	if got := inner.values(); len(got) != 3 {
		t.Fatalf("got %v", got)
	}
}

// A point without its own x value is placed by the time since the
// execution started; one with is placed where it says. A key keeps to
// whichever it started with.
func TestTrackerPlacesPoints(t *testing.T) {
	var logs bytes.Buffer
	tracker := NewTracker(slog.New(slog.NewTextHandler(&logs, nil)))
	tracker.RegisterExecution("E1", time.Now().Add(-2*time.Second))

	at, ok := tracker.Process("E1", "auto", nil)
	if !ok || at < 2 || at > 60 {
		t.Errorf("auto: %v, %v", at, ok)
	}
	five := 5.0
	if at, _ := tracker.Process("E1", "custom", &five); at != 5 {
		t.Errorf("custom: %v", at)
	}
	// Switching from custom to auto, or back, warns once and uses auto.
	if at, _ := tracker.Process("E1", "custom", nil); at < 2 || at > 60 {
		t.Errorf("custom then auto: %v", at)
	}
	if at, _ := tracker.Process("E1", "auto", &five); at == 5 {
		t.Errorf("auto then custom: %v", at)
	}
	if at, _ := tracker.Process("E1", "auto", &five); at == 5 {
		t.Errorf("auto then custom again: %v", at)
	}
	// A custom x value has to keep increasing; one that doesn't is dropped.
	six, four := 6.0, 4.0
	if _, ok := tracker.Process("E1", "steps", &six); !ok {
		t.Error("expected the first point to be kept")
	}
	if _, ok := tracker.Process("E1", "steps", &four); ok {
		t.Error("expected a point placed before the last to be dropped")
	}
	if n := strings.Count(logs.String(), "level=WARN"); n != 3 {
		t.Errorf("expected a warning for each key that switched or went back, got %d:\n%s", n, logs.String())
	}

	tracker.UnregisterExecution("E1")
	if at, ok := tracker.Process("E1", "auto", nil); !ok || at < float64(time.Now().Add(-time.Minute).Unix()) {
		t.Errorf("an unknown execution's point is placed at the time: %v", at)
	}
}

func TestHTTPStoreSendsBatches(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(data, &body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
	}))
	defer server.Close()

	store := NewHTTPStore(server.URL, "token", 2, time.Hour, nil)
	_ = store.Record([]Entry{{RunID: "R1", ExecutionID: "E1", WorkspaceID: "W1", Key: "k", Value: 1, At: 0.5}})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 1 {
		t.Fatalf("expected one batch on close, got %d", len(bodies))
	}
	want := `{"entries":[{"at":0.5,"executionId":"E1","key":"k","runId":"R1","value":1,"workspaceId":"W1"}]}`
	if got, _ := json.Marshal(bodies[0]); string(got) != want {
		t.Fatalf("got %s", got)
	}
	if err := store.Record(point("k", 1)); err == nil {
		t.Error("expected a closed store to refuse points")
	}
}
