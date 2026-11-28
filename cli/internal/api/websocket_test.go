package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// connectTo tries to connect to an engine that answers every request the
// same way.
func connectTo(t *testing.T, status int, body string) error {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	return NewConnection(host, false, "w", "s", nil).Connect(context.Background())
}

func TestConnectRefused(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"with a code", `{"error":"suspended"}`, "suspended"},
		{"without one", "nope", "HTTP 403"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var refused *RefusedError
			if err := connectTo(t, 403, tt.body); !errors.As(err, &refused) {
				t.Fatalf("expected a RefusedError, got %v", err)
			}
			if refused.Reason() != tt.want {
				t.Errorf("Reason() = %q, want %q", refused.Reason(), tt.want)
			}
		})
	}

	// An engine that fails, rather than refusing, is only a failure to connect.
	var refused *RefusedError
	if err := connectTo(t, 503, ""); err == nil || errors.As(err, &refused) {
		t.Errorf("expected a plain failure, got %v", err)
	}
}

func TestErrorResponseDescribe(t *testing.T) {
	plain := ErrorResponse{Error: "not_found"}
	if got := plain.describe(); got != "not_found" {
		t.Errorf("describe() = %v", got)
	}
	frame := `[3, 7, "limit_exceeded", {"max": 3, "limit": "runSteps"}]`
	_, payload, err := ParseEngineMessage([]byte(frame))
	if err != nil {
		t.Fatal(err)
	}
	want := "limit_exceeded (limit: runSteps, max: 3)"
	if got := payload.(ErrorResponse).describe(); got != want {
		t.Errorf("describe() = %v, want %v", got, want)
	}
}
