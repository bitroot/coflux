package worker

import (
	"strings"
	"testing"
)

// A producer registers a stream and is told the engine's id, index and
// head for it, then appends and closes by that index.
func TestProducedStreamReachesTheEngine(t *testing.T) {
	h, x := started(t)
	id := x.Request("stream_register", map[string]any{"execution_id": "R1:1:1", "position": 0, "buffer": 4})
	register := h.engine.Expect(t, "stream_register")
	jsonEqual(t, "stream_register", register.Params, []any{"R1:1:1", 0, 4, nil})
	h.engine.Reply(register, map[string]any{"id": "R1:1_2", "index": 2, "head": 4})
	jsonEqual(t, "register result", rawJSON(x.Response(t, id).Result), map[string]any{"id": "R1:1_2", "index": 2, "head": 4})

	large := strings.Repeat("s", 120)
	x.Send("stream_append", map[string]any{"execution_id": "R1:1:1", "index": 2, "sequence": 5, "value": inline("small")})
	x.Send("stream_append", map[string]any{"execution_id": "R1:1:1", "index": 2, "sequence": 6, "value": inline(large)})
	x.Send("stream_close", map[string]any{"execution_id": "R1:1:1", "index": 2})
	jsonEqual(t, "small item", h.engine.Expect(t, "stream_append").Params, []any{"R1:1:1", 2, 5, []any{"raw", "small", []any{}}})
	largeJSON := []byte(`"` + large + `"`)
	jsonEqual(t, "large item", h.engine.Expect(t, "stream_append").Params, []any{"R1:1:1", 2, 6, []any{"blob", blobKey(largeJSON), len(largeJSON), []any{}}})
	jsonEqual(t, "close", h.engine.Expect(t, "stream_close").Params, []any{"R1:1:1", 2, nil})
}

// A stream whose producer raised is closed with the error, its traceback
// in frames.
func TestStreamClosedByAnErrorCarriesIt(t *testing.T) {
	h, x := started(t)
	x.Send("stream_close", map[string]any{
		"execution_id": "R1:1:1", "index": 0,
		"error": map[string]any{"type": "builtins.RuntimeError", "message": "boom", "traceback": "  File \"/app/gen.py\", line 4, in items\n    raise RuntimeError(\"boom\")\n"},
	})
	jsonEqual(t, "close", h.engine.Expect(t, "stream_close").Params, []any{"R1:1:1", 0, []any{
		"builtins.RuntimeError", "boom", []any{[]any{"/app/gen.py", 4, "items", "raise RuntimeError(\"boom\")"}},
	}})
}

// The registration's reply must name the stream; one that doesn't is an
// error the adapter is told about.
func TestMalformedRegistrationReplyIsAnError(t *testing.T) {
	h, x := started(t)
	id := x.Request("stream_register", map[string]any{"execution_id": "R1:1:1", "position": 0})
	h.engine.Reply(h.engine.Expect(t, "stream_register"), map[string]any{"index": 0})
	if response := x.Response(t, id); response.Error == nil || response.Error.Code != "stream_register_error" {
		t.Fatalf("got %s", response.Raw)
	}
}

// The idle timeout is the CLI's to enforce: when a stream goes quiet for
// longer than it, the CLI closes it with the engine, giving the reason,
// and tells the producer to stop.
func TestIdleStreamIsClosedForTimingOut(t *testing.T) {
	h, x := started(t)
	id := x.Request("stream_register", map[string]any{"execution_id": "R1:1:1", "position": 0, "timeout_ms": 20})
	register := h.engine.Expect(t, "stream_register")
	jsonEqual(t, "stream_register", register.Params, []any{"R1:1:1", 0, nil, 20})
	h.engine.Reply(register, map[string]any{"id": "R1:1_3", "index": 3, "head": -1})
	x.Response(t, id)

	closed := h.engine.Expect(t, "stream_close")
	jsonEqual(t, "close", closed.Params, []any{"R1:1:1", 3, nil, "timeout"})
	forced := x.Expect(t, "stream_force_close")
	jsonEqual(t, "stream_force_close", rawJSON(forced.Params), map[string]any{"execution_id": "R1:1:1", "index": 3, "reason": "timeout"})
}

// A consumer's subscription, acknowledgements and unsubscription reach
// the engine; the items and closure the engine pushes reach the consumer.
func TestConsumedStreamFlowsBothWays(t *testing.T) {
	h, x := started(t)
	stride := map[string]any{"start": 0, "stop": nil, "step": 1}
	x.Send("stream_subscribe", map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 0, "stream_id": "R2:1_0",
		"from_sequence": 0, "prefetch": 16, "stride": stride,
	})
	jsonEqual(t, "stream_subscribe", h.engine.Expect(t, "stream_subscribe").Params, []any{0, "R1:1:1", "R2:1_0", 0, stride, 16})

	large := []byte(`"` + strings.Repeat("i", 150) + `"`)
	h.engine.PutBlob(blobKey(large), large)
	h.engine.Send("stream_items", "R1:1:1", 0, []any{
		[]any{0, []any{"raw", "a", []any{}}},
		[]any{1, []any{"blob", blobKey(large), len(large), []any{}}},
	})
	var items struct {
		ExecutionID    string  `json:"execution_id"`
		SubscriptionID int     `json:"subscription_id"`
		Items          [][]any `json:"items"`
	}
	x.Expect(t, "stream_items").Decode(t, &items)
	if items.ExecutionID != "R1:1:1" || items.SubscriptionID != 0 || len(items.Items) != 2 {
		t.Fatalf("stream_items: %+v", items)
	}
	jsonEqual(t, "first item", items.Items[0], []any{0, map[string]any{"type": "inline", "format": "json", "value": "a"}})
	if second := items.Items[1][1].(map[string]any); second["type"] != "file" || readFile(t, second["path"]) != string(large) {
		t.Errorf("second item: %v", items.Items[1])
	}

	x.Send("stream_ack", map[string]any{"execution_id": "R1:1:1", "subscription_id": 0, "count": 2, "sequence": 1})
	jsonEqual(t, "stream_ack", h.engine.Expect(t, "stream_ack").Params, []any{"R1:1:1", 0, 2, 1})

	h.engine.Send("stream_closed", "R1:1:1", 0, "errored", map[string]any{"type": "E", "message": "m", "frames": []any{}})
	jsonEqual(t, "stream_closed", rawJSON(x.Expect(t, "stream_closed").Params), map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 0, "reason": "errored",
		"error": map[string]any{"type": "E", "message": "m", "frames": []any{}},
	})
	h.engine.Send("stream_closed", "R1:1:1", 1, "complete", nil)
	jsonEqual(t, "clean close", rawJSON(x.Expect(t, "stream_closed").Params), map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 1, "reason": "complete",
	})

	x.Send("stream_unsubscribe", map[string]any{"execution_id": "R1:1:1", "subscription_id": 2})
	jsonEqual(t, "stream_unsubscribe", h.engine.Expect(t, "stream_unsubscribe").Params, []any{"R1:1:1", 2})
}

func TestDemandReachesTheProducer(t *testing.T) {
	h, x := started(t)
	h.engine.Send("stream_demand", "R1:1:1", 2, 5)
	jsonEqual(t, "stream_demand", rawJSON(x.Expect(t, "stream_demand").Params), map[string]any{"execution_id": "R1:1:1", "index": 2, "n": 5})
}

// After a reconnect, an open subscription is made again from the next
// item the consumer hasn't been sent, restating the credit accounting, as
// the engine may have lost it.
func TestSubscriptionIsMadeAgainAfterAReconnect(t *testing.T) {
	h, x := started(t)
	x.Send("stream_subscribe", map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 4, "stream_id": "R2:1_0",
		"from_sequence": 0, "prefetch": 16, "stride": map[string]any{"start": 0, "stop": nil, "step": 2},
	})
	h.engine.Expect(t, "stream_subscribe")
	h.engine.Send("stream_items", "R1:1:1", 4, []any{
		[]any{0, []any{"raw", "a", []any{}}},
		[]any{2, []any{"raw", "b", []any{}}},
	})
	x.Expect(t, "stream_items")
	x.Send("stream_ack", map[string]any{"execution_id": "R1:1:1", "subscription_id": 4, "count": 1, "sequence": 0})
	h.engine.Expect(t, "stream_ack")
	// One that's finished isn't made again.
	x.Send("stream_subscribe", map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 5, "stream_id": "R3:1_0", "from_sequence": 0, "prefetch": 16,
	})
	h.engine.Expect(t, "stream_subscribe")
	x.Send("stream_unsubscribe", map[string]any{"execution_id": "R1:1:1", "subscription_id": 5})
	h.engine.Expect(t, "stream_unsubscribe")

	h.engine.Greet("R1:1:1")
	h.engine.Drop()
	again := h.engine.Expect(t, "stream_subscribe")
	if again.Conn != 2 {
		t.Fatalf("expected the subscription again on the second connection, got connection %d", again.Conn)
	}
	jsonEqual(t, "re-subscribe", again.Params, []any{
		4, "R1:1:1", "R2:1_0", 3, map[string]any{"start": 0, "stop": nil, "step": 2}, 16,
		map[string]any{"delivered": 2, "acked_count": 1, "acked_seq": 0},
	})
	if n := len(h.engine.Frames("stream_subscribe")); n != 3 {
		t.Errorf("expected only the open subscription to be made again, got %d subscribes in all", n)
	}
}

// A subscription whose consumer the engine no longer lists is dropped, not
// made again.
func TestSubscriptionOfAForgottenConsumerIsDropped(t *testing.T) {
	h, x := started(t)
	x.Send("stream_subscribe", map[string]any{
		"execution_id": "R1:1:1", "subscription_id": 0, "stream_id": "R2:1_0", "from_sequence": 0, "prefetch": 16,
	})
	h.engine.Expect(t, "stream_subscribe")

	h.engine.Greet()
	h.engine.Drop()
	h.engine.WaitConnections(t, 2)
	h.execute("R1:2:1")
	if n := len(h.engine.Frames("stream_subscribe")); n != 1 {
		t.Errorf("expected no subscription to be made again, got %d subscribes in all", n)
	}
}
