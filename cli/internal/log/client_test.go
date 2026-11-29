package log

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// A tail's history comes a page at a time, each asked for once the last has
// been handled, and what arrives meanwhile is handed over after all of it.
func TestStreamHandsOverHistoryThenWhatArrived(t *testing.T) {
	asked := make(chan string, 1)
	upgrader := websocket.Upgrader{Subprotocols: []string{"v1"}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("run") != "R1" {
			http.Error(w, "run_required", http.StatusBadRequest)
			return
		}
		token, _ := base64.RawURLEncoding.DecodeString(websocket.Subprotocols(r)[0][len("bearer."):])
		if string(token) != "secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		send := func(frame string) { _ = conn.WriteMessage(websocket.TextMessage, []byte(frame)) }
		send(`[0,[{"template":"one"}],true]`)
		send(`[1,[{"template":"three"}]]`)
		_, message, err := conn.ReadMessage()
		if err != nil {
			return
		}
		asked <- string(message)
		send(`[0,[{"template":"two"}],false]`)
		send(`[1,[{"template":"four"}]]`)
		// Until the client goes.
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var batches [][]string
	stop := errors.New("enough")
	client := NewClient(server.URL+"/logs", "secret")
	err := client.Stream(ctx, url.Values{"run": {"R1"}}, func(entries []LogEntry) error {
		var templates []string
		for _, entry := range entries {
			templates = append(templates, entry.Template)
		}
		batches = append(batches, templates)
		if len(batches) == 4 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatalf("stream ended with %v", err)
	}
	want := [][]string{{"one"}, {"two"}, {"three"}, {"four"}}
	if !reflect.DeepEqual(batches, want) {
		t.Fatalf("got %v, want %v", batches, want)
	}
	if message := <-asked; message != "next" {
		t.Fatalf("asked for more with %q", message)
	}

	// A refusal is reported by its status.
	err = NewClient(server.URL+"/logs", "wrong").Stream(ctx, url.Values{"run": {"R1"}}, nil)
	if err == nil || err.Error() != "HTTP 401" {
		t.Fatalf("a wrong token gave %v", err)
	}
}
