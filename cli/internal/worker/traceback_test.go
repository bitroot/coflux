package worker

import (
	"reflect"
	"testing"
)

// Tracebacks are read as Python formats them. Anything else is kept whole,
// as a single frame with no location, so that nothing is lost.
func TestParseTraceback(t *testing.T) {
	cases := []struct {
		name      string
		traceback string
		want      []any
	}{
		{"none", "", []any{}},
		{
			"python",
			"Traceback (most recent call last):\n" +
				"  File \"/app/a.py\", line 3, in main\n" +
				"    run()\n" +
				"  File \"/app/b.py\", line 10, in run\n" +
				"    raise KeyError('k')\n" +
				"KeyError: 'k'",
			[]any{
				[]any{"/app/a.py", 3, "main", "run()"},
				[]any{"/app/b.py", 10, "run", "raise KeyError('k')"},
			},
		},
		{
			// Python leaves the source out when it can't read it.
			"python without source",
			"  File \"<string>\", line 1, in <module>\n" +
				"  File \"/app/b.py\", line 2, in f\n" +
				"ValueError",
			[]any{
				[]any{"<string>", 1, "<module>", ""},
				[]any{"/app/b.py", 2, "f", ""},
			},
		},
		{
			"another language",
			"Error: boom\n    at run (/app/index.js:3:9)\n    at main (/app/index.js:7:1)",
			[]any{[]any{"", 0, "", "Error: boom\n    at run (/app/index.js:3:9)\n    at main (/app/index.js:7:1)"}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := parseTraceback(c.traceback); !reflect.DeepEqual(got, c.want) {
				t.Errorf("got %#v\nwant %#v", got, c.want)
			}
		})
	}
}
