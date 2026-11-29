package main

import "testing"

func TestFormatDataPlain(t *testing.T) {
	asset := map[string]any{"type": "asset", "assetId": "A1", "asset": map[string]any{"name": "out", "totalCount": 3.0, "totalSize": 2048.0}}
	tests := []struct {
		name       string
		data       any
		references []any
		want       string
	}{
		{"a string", "hi", nil, `"hi"`},
		{"an integer", 3.0, nil, "3"},
		{"a float", 0.25, nil, "0.25"},
		{"booleans and null", []any{true, false, nil}, nil, "[True, False, None]"},
		{"an empty dict", map[string]any{"type": "dict", "items": []any{}}, nil, "{}"},
		{"a nested dict", map[string]any{"type": "dict", "items": []any{"a", map[string]any{"type": "dict", "items": []any{"b", 1.0}}}}, nil,
			"{\n  \"a\" ↦ {\n    \"b\" ↦ 1\n  }\n}"},
		{"an empty set", map[string]any{"type": "set", "items": []any{}}, nil, "∅"},
		{"a tuple", map[string]any{"type": "tuple", "items": []any{1.0, "x"}}, nil, `(1, "x")`},
		{"a datetime", map[string]any{"type": "datetime", "value": "2026-11-29T20:38:35Z"}, nil, "2026-11-29T20:38:35Z"},
		{"a duration", map[string]any{"type": "duration", "value": 90061.5}, nil, "1d1h1m1.5s"},
		{"a decimal", map[string]any{"type": "decimal", "value": "1.10"}, nil, "1.10"},
		{"a uuid", map[string]any{"type": "uuid", "value": "u-1"}, nil, "u-1"},
		{"an asset", ref(0), []any{asset}, `<asset "out" (3 files, 2.0KiB)>`},
		{"an unnamed asset", ref(0), []any{map[string]any{"type": "asset", "asset": map[string]any{"totalCount": 1.0, "totalSize": 1.0}}}, "<asset (1 files, 1 bytes)>"},
		{"an execution", ref(0), []any{map[string]any{"type": "execution", "module": "m", "target": "t"}}, "<execution m/t>"},
		{"a fragment", ref(0), []any{map[string]any{"type": "fragment", "format": "pickle", "size": 10.0}}, "<fragment pickle (10 bytes)>"},
		{"an input", ref(0), []any{map[string]any{"type": "input", "inputId": "R/i1"}}, "<input R/i1>"},
		{"a reference that isn't there", ref(3), nil, "<ref ?>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatDataPlain(tt.data, tt.references); got != tt.want {
				t.Errorf("formatDataPlain() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatDataInColourReadsTheSame(t *testing.T) {
	data := []any{"s", 1.0, true, nil, map[string]any{"type": "dict", "items": []any{"k", map[string]any{"type": "duration", "value": 60.0}}}}
	if got, want := plainText(formatData(data, nil)), formatDataPlain(data, nil); got != want {
		t.Errorf("formatData() = %q, want %q", got, want)
	}
}

func TestFormatDataCompactIsOneLine(t *testing.T) {
	data := map[string]any{"type": "dict", "items": []any{"a", 1.0, "b", []any{2.0}}}
	if got := formatDataCompact(data, nil); got != `{"a" ↦ 1, "b" ↦ [2]}` {
		t.Errorf("formatDataCompact() = %q", got)
	}
}

func TestFormatDuration(t *testing.T) {
	tests := map[float64]string{0: "0s", 59: "59s", 60: "1m", 3600: "1h", 86400: "1d", 90: "1m30s", 0.5: "0.5s"}
	for seconds, want := range tests {
		if got := formatDuration(seconds); got != want {
			t.Errorf("formatDuration(%v) = %q, want %q", seconds, got, want)
		}
	}
}

func TestFormatLogReference(t *testing.T) {
	tests := []struct {
		ref  any
		want string
	}{
		{map[string]any{"type": "asset", "name": "out", "totalCount": 2.0, "totalSize": 10.0}, `<asset "out" (2 files, 10 bytes)>`},
		{map[string]any{"type": "asset", "totalCount": 2.0, "totalSize": 10.0}, "<asset (2 files, 10 bytes)>"},
		{map[string]any{"type": "execution"}, "<execution>"},
		{map[string]any{"type": "fragment", "format": "f", "size": 1.0}, "<fragment f (1 bytes)>"},
		{map[string]any{"type": "input"}, "<input>"},
		{"nonsense", "<ref ?>"},
	}
	for _, tt := range tests {
		if got := formatLogReference(tt.ref); got != tt.want {
			t.Errorf("formatLogReference(%v) = %q, want %q", tt.ref, got, tt.want)
		}
	}
}
