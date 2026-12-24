package checkpoint

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
	"github.com/bitroot/coflux/cli/internal/workertest"
)

// delta is one delivery to the sink, with values reduced to their data.
type delta struct {
	executionID string
	set         map[string]any
	reset       []string
}

// recordingSink records each delta it's given, failing while fail is set,
// and holding each delivery until released while hold is set.
type recordingSink struct {
	mu     sync.Mutex
	deltas []delta
	fail   error
	hold   chan struct{}
}

func (s *recordingSink) SetCheckpoints(ctx context.Context, executionID string, set map[string]*adapter.Value, reset []string, _ bool) error {
	s.mu.Lock()
	hold, fail := s.hold, s.fail
	s.mu.Unlock()
	if hold != nil {
		<-hold
	}
	if fail != nil {
		return fail
	}
	values := make(map[string]any, len(set))
	for name, v := range set {
		values[name] = v.Value
	}
	sorted := append([]string(nil), reset...)
	sort.Strings(sorted)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deltas = append(s.deltas, delta{executionID, values, sorted})
	return nil
}

func (s *recordingSink) delivered() []delta {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]delta(nil), s.deltas...)
}

func newThrottle() (*Throttle, *recordingSink, *workertest.Clock) {
	sink := &recordingSink{}
	clock := workertest.NewClock()
	throttle := NewThrottle(sink, time.Second)
	throttle.now = clock.Now
	throttle.afterFunc = func(d time.Duration, f func()) timer { return clock.AfterFunc(d, f) }
	return throttle, sink, clock
}

func value(v any) *adapter.Value {
	return &adapter.Value{Type: "inline", Format: "json", Value: v}
}

func set(name string, v any) map[string]*adapter.Value {
	return map[string]*adapter.Value{name: value(v)}
}

func expectDeltas(t *testing.T, sink *recordingSink, want ...delta) {
	t.Helper()
	got := sink.delivered()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered:\n got  %+v\n want %+v", got, want)
	}
}

func TestFirstWriteIsDeliveredAtOnce(t *testing.T) {
	throttle, sink, _ := newThrottle()
	if err := throttle.Record(context.Background(), "E1", set("n", 1), []string{"r"}); err != nil {
		t.Fatal(err)
	}
	expectDeltas(t, sink, delta{"E1", map[string]any{"n": 1}, []string{"r"}})
}

// Writes within the window are held, and land together, last write
// winning, when it closes.
func TestWritesWithinTheWindowAreCoalesced(t *testing.T) {
	throttle, sink, clock := newThrottle()
	ctx := context.Background()
	_ = throttle.Record(ctx, "E1", set("n", 1), nil)
	for i := 2; i <= 48; i++ {
		clock.Advance(10 * time.Millisecond)
		_ = throttle.Record(ctx, "E1", set("n", i), nil)
	}
	_ = throttle.Record(ctx, "E1", set("other", "x"), nil)
	expectDeltas(t, sink, delta{"E1", map[string]any{"n": 1}, nil})

	clock.Advance(time.Second)
	expectDeltas(t, sink,
		delta{"E1", map[string]any{"n": 1}, nil},
		delta{"E1", map[string]any{"n": 48, "other": "x"}, nil},
	)
}

// A name is set or reset, whichever came last, never both.
func TestLaterOperationOnANameReplacesTheEarlier(t *testing.T) {
	throttle, sink, clock := newThrottle()
	ctx := context.Background()
	_ = throttle.Record(ctx, "E1", set("first", 0), nil)
	_ = throttle.Record(ctx, "E1", set("a", 1), nil)
	_ = throttle.Record(ctx, "E1", nil, []string{"a"})
	_ = throttle.Record(ctx, "E1", nil, []string{"b"})
	_ = throttle.Record(ctx, "E1", set("b", 2), nil)
	clock.Advance(time.Second)
	expectDeltas(t, sink,
		delta{"E1", map[string]any{"first": 0}, nil},
		delta{"E1", map[string]any{"b": 2}, []string{"a"}},
	)
}

// Once the window has passed quietly, the next write goes at once again.
func TestWriteAfterAQuietWindowIsDeliveredAtOnce(t *testing.T) {
	throttle, sink, clock := newThrottle()
	ctx := context.Background()
	_ = throttle.Record(ctx, "E1", set("n", 1), nil)
	clock.Advance(time.Second)
	_ = throttle.Record(ctx, "E1", set("n", 2), nil)
	expectDeltas(t, sink,
		delta{"E1", map[string]any{"n": 1}, nil},
		delta{"E1", map[string]any{"n": 2}, nil},
	)
}

// The window is measured from the last delivery, not from the write.
func TestHeldWriteLandsWhenTheWindowFromTheLastDeliveryCloses(t *testing.T) {
	throttle, sink, clock := newThrottle()
	ctx := context.Background()
	_ = throttle.Record(ctx, "E1", set("n", 1), nil)
	clock.Advance(900 * time.Millisecond)
	_ = throttle.Record(ctx, "E1", set("n", 2), nil)
	clock.Advance(99 * time.Millisecond)
	if n := len(sink.delivered()); n != 1 {
		t.Fatalf("expected the write held, got %d deliveries", n)
	}
	clock.Advance(time.Millisecond)
	if n := len(sink.delivered()); n != 2 {
		t.Fatalf("expected the write delivered, got %d deliveries", n)
	}
}

// Each execution has a window of its own.
func TestExecutionsAreThrottledApart(t *testing.T) {
	throttle, sink, _ := newThrottle()
	ctx := context.Background()
	_ = throttle.Record(ctx, "E1", set("n", 1), nil)
	_ = throttle.Record(ctx, "E2", set("n", 2), nil)
	expectDeltas(t, sink,
		delta{"E1", map[string]any{"n": 1}, nil},
		delta{"E2", map[string]any{"n": 2}, nil},
	)
}

// A flush delivers what's held straight away, and leaves nothing for the
// window to deliver again.
func TestFlushDeliversWhatsHeld(t *testing.T) {
	throttle, sink, clock := newThrottle()
	ctx := context.Background()
	_ = throttle.Record(ctx, "E1", set("n", 1), nil)
	_ = throttle.Record(ctx, "E1", set("n", 2), nil)
	if err := throttle.Flush(ctx, "E1"); err != nil {
		t.Fatal(err)
	}
	expectDeltas(t, sink,
		delta{"E1", map[string]any{"n": 1}, nil},
		delta{"E1", map[string]any{"n": 2}, nil},
	)
	clock.Advance(time.Second)
	if n := len(sink.delivered()); n != 2 {
		t.Fatalf("expected nothing more after the flush, got %d deliveries", n)
	}
	if n := clock.Pending(); n != 0 {
		t.Fatalf("expected no timer left, got %d", n)
	}
}

func TestFlushWithNothingHeldDeliversNothing(t *testing.T) {
	throttle, sink, _ := newThrottle()
	ctx := context.Background()
	if err := throttle.Flush(ctx, "unknown"); err != nil {
		t.Fatal(err)
	}
	_ = throttle.Record(ctx, "E1", set("n", 1), nil)
	if err := throttle.Flush(ctx, "E1"); err != nil {
		t.Fatal(err)
	}
	if n := len(sink.delivered()); n != 1 {
		t.Fatalf("expected only the first write, got %d deliveries", n)
	}
}

// A delivery that fails is kept, to go with the next, and anything written
// meanwhile wins over it.
func TestFailedDeliveryIsRetriedWithNewerWritesWinning(t *testing.T) {
	throttle, sink, _ := newThrottle()
	ctx := context.Background()
	sink.fail = errors.New("disconnected")
	if err := throttle.Record(ctx, "E1", map[string]*adapter.Value{"a": value(1), "b": value(1)}, nil); err == nil {
		t.Fatal("expected the failed delivery to be reported")
	}
	_ = throttle.Record(ctx, "E1", set("b", 2), nil)
	if err := throttle.Flush(ctx, "E1"); err == nil {
		t.Fatal("expected the failed flush to be reported")
	}

	sink.mu.Lock()
	sink.fail = nil
	sink.mu.Unlock()
	if err := throttle.Flush(ctx, "E1"); err != nil {
		t.Fatal(err)
	}
	expectDeltas(t, sink, delta{"E1", map[string]any{"a": 1, "b": 2}, nil})
}

// A write made while a delivery is in flight goes after it, so the older
// value can't land last and become the stored one.
func TestDeliveriesLandInTheOrderTheyWereTaken(t *testing.T) {
	throttle, sink, _ := newThrottle()
	ctx := context.Background()
	hold := make(chan struct{})
	sink.hold = hold

	first := make(chan error, 1)
	go func() { first <- throttle.Record(ctx, "E1", set("n", 1), nil) }()
	// The first delivery is under way, so this is held for the window.
	waitFor(t, func() bool {
		throttle.mu.Lock()
		defer throttle.mu.Unlock()
		st := throttle.execs["E1"]
		return st != nil && len(st.pending) == 0
	})
	_ = throttle.Record(ctx, "E1", set("n", 2), nil)
	flushed := make(chan error, 1)
	go func() { flushed <- throttle.Flush(ctx, "E1") }()

	close(hold)
	<-first
	<-flushed
	expectDeltas(t, sink,
		delta{"E1", map[string]any{"n": 1}, nil},
		delta{"E1", map[string]any{"n": 2}, nil},
	)
}

// Removing a finished execution drops what's held for it, and its timer.
func TestRemoveDropsAnExecutionsState(t *testing.T) {
	throttle, sink, clock := newThrottle()
	ctx := context.Background()
	_ = throttle.Record(ctx, "E1", set("n", 1), nil)
	_ = throttle.Record(ctx, "E1", set("n", 2), nil)
	throttle.Remove("E1")
	clock.Advance(time.Second)
	if n := len(sink.delivered()); n != 1 {
		t.Fatalf("expected the held write dropped, got %d deliveries", n)
	}
	// And the next write is a first again.
	_ = throttle.Record(ctx, "E1", set("n", 3), nil)
	if n := len(sink.delivered()); n != 2 {
		t.Fatalf("expected the write after removal delivered at once, got %d deliveries", n)
	}
}

func TestDefaultInterval(t *testing.T) {
	if got := NewThrottle(&recordingSink{}, 0).interval; got != DefaultInterval {
		t.Fatalf("interval = %v, want %v", got, DefaultInterval)
	}
}

func waitFor(t *testing.T, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(workertest.Wait)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}
