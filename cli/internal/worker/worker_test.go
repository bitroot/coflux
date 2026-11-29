package worker

import (
	"errors"
	"fmt"
	"testing"

	"github.com/bitroot/coflux/cli/internal/api"
	"github.com/gorilla/websocket"
)

func TestRefusalReason(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"refused before connecting", fmt.Errorf("connect: %w", &api.RefusedError{StatusCode: 403, Code: "suspended"}), "suspended"},
		{"closed for a limit", &websocket.CloseError{Code: 1008, Text: "limit_exceeded"}, "limit_exceeded"},
		{"closed for something else", &websocket.CloseError{Code: 1001, Text: "replaced"}, ""},
		{"lost", errors.New("connection reset"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := refusalReason(tt.err); got != tt.want {
				t.Errorf("refusalReason() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNextReconnectWait(t *testing.T) {
	// A connection that keeps failing is left a little longer each time.
	wait := initialReconnectWait
	for range 10 {
		wait = nextReconnectWait(wait, false, false)
	}
	if wait != maxReconnectWait {
		t.Errorf("after failures, wait = %v, want %v", wait, maxReconnectWait)
	}
	// One that was made starts again.
	if got := nextReconnectWait(wait, true, false); got != 2*initialReconnectWait {
		t.Errorf("after a connection, wait = %v", got)
	}
	// One that's refused is left for much longer, even if it was made first.
	wait = initialReconnectWait
	for range 20 {
		wait = nextReconnectWait(wait, true, true)
	}
	if wait != maxRefusedWait {
		t.Errorf("after refusals, wait = %v, want %v", wait, maxRefusedWait)
	}
	// And goes back to the usual once it's lost for another reason.
	if got := nextReconnectWait(wait, false, false); got != maxReconnectWait {
		t.Errorf("after a refusal, wait = %v, want %v", got, maxReconnectWait)
	}
}
