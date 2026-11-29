package main

import "testing"

func TestParseQueueDependencyHold(t *testing.T) {
	tests := []struct {
		name string
		raw  map[string]any
		want string
	}{
		{"with a reason", map[string]any{"type": "hold", "reason": "quota_exceeded"}, "project on hold (quota_exceeded)"},
		{"without one", map[string]any{"type": "hold"}, "project on hold"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parseQueueDependency(tt.raw)
			if !ok || got != tt.want {
				t.Errorf("parseQueueDependency() = %q, %v, want %q", got, ok, tt.want)
			}
		})
	}
}
