package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestUnauthorizedWithoutATokenSaysNoneWasSent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
	}))
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")

	_, err := NewClient(host, false, "").GetWorkspaces(context.Background())
	if err == nil {
		t.Fatal("expected an error")
	}
	// The code comes first, as it is, for whatever matches on it.
	if !strings.HasPrefix(err.Error(), "unauthorized\n") || !strings.Contains(err.Error(), "no token was sent") {
		t.Errorf("without a token: %q", err)
	}

	// With one, the engine's answer is all there is to say.
	_, err = NewClient(host, false, "a-token").GetWorkspaces(context.Background())
	if err == nil || err.Error() != "unauthorized" {
		t.Errorf("with a token: %q", err)
	}
}
