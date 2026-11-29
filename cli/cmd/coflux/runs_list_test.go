package main

import (
	"slices"
	"testing"
)

func TestListRuns(t *testing.T) {
	data := map[string]any{
		"Ra": map[string]any{"module": "m", "target": "one", "createdAt": float64(1), "outcome": "completed", "active": nil},
		// Something of it is unfinished, which is how it stands, whatever its
		// first step came to.
		"Rb": map[string]any{"module": "m", "target": "two", "createdAt": float64(3), "outcome": "errored", "active": "running"},
		"Rc": map[string]any{
			"module": "other", "target": "one", "createdAt": float64(2), "outcome": "errored", "active": nil,
			"createdBy": map[string]any{"type": "user", "externalId": "u1"},
		},
	}
	ids := func(entries []runEntry) []string {
		var ids []string
		for _, e := range entries {
			ids = append(ids, e.id)
		}
		return ids
	}
	tests := []struct {
		name   string
		module string
		status string
		want   []string
	}{
		{"newest first", "", "", []string{"Rb", "Rc", "Ra"}},
		{"by module", "m", "", []string{"Rb", "Ra"}},
		{"by status", "", "errored", []string{"Rc"}},
		{"by what's unfinished", "", "running", []string{"Rb"}},
		{"by both", "other", "completed", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ids(listRuns(data, tt.module, tt.status)); !slices.Equal(got, tt.want) {
				t.Errorf("listRuns() = %v, want %v", got, tt.want)
			}
		})
	}
	if by := listRuns(data, "other", "")[0].createdBy; by != "user u1" {
		t.Errorf("createdBy = %q, want %q", by, "user u1")
	}
}
