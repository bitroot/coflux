package enginetest

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	topical "github.com/joefreeman/topical/client_go"
)

func get(t *testing.T, e *Engine, method, path, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, "http://"+e.Host()+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(data))
}

func TestARouteGivesItsResponsesInTurnThenKeepsTheLast(t *testing.T) {
	e := New(t)
	e.Handle("POST", "/api/x", Response{Status: 500, Body: map[string]any{"error": "first"}}, Response{Body: map[string]any{"ok": true}})
	for _, want := range []string{`500 {"error":"first"}`, `200 {"ok":true}`, `200 {"ok":true}`} {
		status, body := get(t, e, "POST", "/api/x", `{"n": 1}`)
		if got := strconv.Itoa(status) + " " + body; got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	if requests := e.Received("POST", "/api/x"); len(requests) != 3 || requests[0].JSON(t)["n"] != float64(1) {
		t.Errorf("requests = %v", requests)
	}
}

func TestWhatIsntSetIsNotFound(t *testing.T) {
	e := New(t)
	for _, path := range []string{"/api/nothing", "/topics/nothing", "/blobs/nothing"} {
		if status, _ := get(t, e, "GET", path, ""); status != http.StatusNotFound {
			t.Errorf("%s: status %d", path, status)
		}
	}
	if len(e.Requests()) != 3 {
		t.Errorf("requests = %v", e.Requests())
	}
}

func TestATopicIsSnapshottedAsItsLastValueAndSubscribedToInTurn(t *testing.T) {
	e := New(t)
	e.Topic("things", map[string]any{"n": 1}, map[string]any{"n": 2})
	if _, body := get(t, e, "GET", "/topics/things", ""); body != `{"n":2}` {
		t.Errorf("snapshot = %s", body)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := topical.Connect(ctx, "ws://"+e.Host()+"/topics", topical.WithReconnect(false))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sub := client.Subscribe("things", nil)
	defer sub.Unsubscribe()
	var last any
	for last == nil || last.(map[string]any)["n"] != float64(2) {
		select {
		case last = <-sub.Values():
		case <-ctx.Done():
			t.Fatalf("got %v, never the second value", last)
		}
	}

	missing := client.Subscribe("nothing", nil)
	select {
	case err := <-missing.Err():
		if err == nil || err.Error() != "not_found" {
			t.Errorf("err = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("no error for a topic with no values")
	}
}
