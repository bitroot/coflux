package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/bitroot/coflux/cli/internal/tags"
	"github.com/bitroot/coflux/cli/internal/version"
)

// received is the last request a stand-in engine was sent.
type received struct {
	mu     sync.Mutex
	path   string
	header http.Header
	body   []byte
}

func (r *received) get() (string, http.Header, []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.path, r.header, r.body
}

// answering serves every request with the status and body, recording the
// last one.
func answering(t *testing.T, status int, body string) (*httptest.Server, *received) {
	t.Helper()
	last := &received{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		last.mu.Lock()
		last.path, last.header, last.body = r.URL.Path, r.Header.Clone(), data
		last.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server, last
}

func clientFor(server *httptest.Server, token string) *Client {
	return NewClient(strings.TrimPrefix(server.URL, "http://"), false, token)
}

// The engine's validation details are printed one field to a line, in a
// fixed order, with its reasons in words.
func TestErrorDetailsArePrintedByField(t *testing.T) {
	server, _ := answering(t, http.StatusBadRequest, `{
		"error": "bad_request",
		"message": "invalid pool",
		"details": {"pools": {"p": {"launcher": {"region": "required", "image": "too_long"}}}, "name": "something_new", "count": 3}
	}`)
	_, err := clientFor(server, "t").CreatePool(context.Background(), "W1", "p", map[string]any{}, true)
	want := "bad_request: invalid pool\n" +
		"  count: 3\n" +
		"  name: something_new\n" +
		"  pools.p.launcher.image: too long\n" +
		"  pools.p.launcher.region: required"
	if err == nil || err.Error() != want {
		t.Fatalf("got:\n%v\nwant:\n%s", err, want)
	}
}

func TestErrorThatIsntTheEnginesIsPrintedAsItCame(t *testing.T) {
	server, _ := answering(t, http.StatusBadGateway, `<html>gateway</html>`)
	_, err := clientFor(server, "t").GetWorkspaces(context.Background())
	if err == nil || err.Error() != "HTTP 502: <html>gateway</html>" {
		t.Fatalf("got %v", err)
	}
}

func TestVersionMismatchIsTyped(t *testing.T) {
	server, _ := answering(t, http.StatusConflict, `{"error":"version_mismatch","details":{"engine":"0.14.0","expected":"0.14"}}`)
	var mismatch *version.VersionMismatchError
	_, err := clientFor(server, "t").CreateSession(context.Background(), "W1", nil, nil)
	if !errors.As(err, &mismatch) || mismatch.EngineVersion != "0.14.0" {
		t.Fatalf("post: %v", err)
	}
	_, err = clientFor(server, "t").GetWorkspaces(context.Background())
	if !errors.As(err, &mismatch) {
		t.Fatalf("get: %v", err)
	}
}

// A request carries the token as a bearer, and a released CLI's API
// version; neither is sent when there's none to send.
func TestRequestHeaders(t *testing.T) {
	server, last := answering(t, http.StatusOK, `{}`)

	previous := version.Version
	version.Version = "0.13.4"
	t.Cleanup(func() { version.Version = previous })
	if _, err := clientFor(server, "secret").GetWorkspaces(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, header, _ := last.get()
	if header.Get("Authorization") != "Bearer secret" || header.Get("X-API-Version") != "0.13" {
		t.Errorf("headers: %v", header)
	}

	version.Version = "dev"
	if _, err := clientFor(server, "").GetWorkspaces(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, header, _ = last.get()
	if _, ok := header["Authorization"]; ok {
		t.Errorf("sent a token when there was none: %v", header)
	}
	if _, ok := header["X-Api-Version"]; ok {
		t.Errorf("a development build sent a version: %v", header)
	}
}

func TestCreateSessionSendsWhatTheWorkerProvides(t *testing.T) {
	server, last := answering(t, http.StatusOK, `{"sessionId":"S9"}`)
	id, err := clientFor(server, "").CreateSession(context.Background(), "W1", tags.Set{"gpu": {List: []string{"A100"}}}, nil)
	if err != nil || id != "S9" {
		t.Fatalf("got %q, %v", id, err)
	}
	path, header, body := last.get()
	if path != "/api/create_session" || header.Get("Content-Type") != "application/json" {
		t.Errorf("request: %s %v", path, header)
	}
	if string(body) != `{"provides":{"gpu":["A100"]},"workspaceId":"W1"}` {
		t.Errorf("body: %s", body)
	}
}

// Archived workspaces are left out: one can share its name with a live one.
func TestArchivedWorkspacesAreLeftOut(t *testing.T) {
	server, _ := answering(t, http.StatusOK, `{"W1":{"name":"dev","state":"archived"},"W2":{"name":"dev","state":"active"}}`)
	workspaces, err := clientFor(server, "").GetWorkspaces(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := workspaces["W1"]; ok || len(workspaces) != 1 {
		t.Fatalf("got %v", workspaces)
	}
}

func TestResponseThatIsntJSONIsAnError(t *testing.T) {
	server, _ := answering(t, http.StatusOK, `not json`)
	if _, err := clientFor(server, "").GetWorkspaces(context.Background()); err == nil || !strings.Contains(err.Error(), "failed to parse response") {
		t.Fatalf("got %v", err)
	}
	if _, err := clientFor(server, "").CreateSession(context.Background(), "W1", nil, nil); err == nil || !strings.Contains(err.Error(), "failed to parse response") {
		t.Fatalf("got %v", err)
	}
}

func TestEngineThatCantBeReachedIsAnError(t *testing.T) {
	server, _ := answering(t, http.StatusOK, `{}`)
	client := clientFor(server, "")
	server.Close()
	if _, err := client.GetWorkspaces(context.Background()); err == nil || !strings.Contains(err.Error(), "request failed") {
		t.Fatalf("got %v", err)
	}
}
