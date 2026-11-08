package metric

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// A timer's flush that's still sending when the store closes is waited for,
// so a worker that exits once Close returns doesn't lose it.
func TestCloseWaitsForAFlushInFlight(t *testing.T) {
	var delivered atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		delivered.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	store := NewHTTPStore(server.URL, "", "", 100, 10*time.Millisecond, nil)
	if err := store.Record([]Entry{{RunID: "R", ExecutionID: "R:1:1", WorkspaceID: "W", Key: "k", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	// Long enough for the timer to have fired and its flush to be sending.
	time.Sleep(50 * time.Millisecond)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if !delivered.Load() {
		t.Fatal("Close returned before the flush in flight was delivered")
	}
}
