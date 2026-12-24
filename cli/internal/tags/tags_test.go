package tags

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestParse(t *testing.T) {
	got := Parse([]string{"gpu:A100,H100", "region:eu;fast", "gpu:L4"})
	want := Set{
		"gpu":    {List: []string{"A100", "H100", "L4"}},
		"region": {List: []string{"eu"}},
		"fast":   {Any: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Parse = %#v, want %#v", got, want)
	}
	if got.Format() != "fast gpu:A100,H100,L4 region:eu" {
		t.Errorf("Format = %q", got.Format())
	}
}

func TestJSON(t *testing.T) {
	var set Set
	if err := json.Unmarshal([]byte(`{"gpu":true,"region":["eu"],"zone":"a","old":false}`), &set); err != nil {
		t.Fatal(err)
	}
	want := Set{
		"gpu":    {Any: true},
		"region": {List: []string{"eu"}},
		"zone":   {List: []string{"a"}},
		"old":    {List: []string{}},
	}
	if !reflect.DeepEqual(set, want) {
		t.Errorf("Unmarshal = %#v, want %#v", set, want)
	}
	data, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"gpu":true,"old":[],"region":["eu"],"zone":["a"]}` {
		t.Errorf("Marshal = %s", data)
	}
}

func TestCanMeet(t *testing.T) {
	a100 := Values{List: []string{"A100"}}
	h100 := Values{List: []string{"H100"}}
	anyValue := Values{Any: true}
	tests := []struct {
		name                        string
		provides, accepts, requires Set
		want                        bool
	}{
		{"any is met by a value", Set{"gpu": a100}, nil, Set{"gpu": anyValue}, true},
		{"any is met by any", Set{"gpu": anyValue}, nil, Set{"gpu": anyValue}, true},
		{"a value isn't met by any", Set{"gpu": anyValue}, nil, Set{"gpu": a100}, false},
		{"any isn't met by nothing", nil, nil, Set{"gpu": anyValue}, false},
		{"accepting any takes a value", nil, Set{"gpu": anyValue}, Set{"gpu": a100}, true},
		{"accepting any takes only what asks", nil, Set{"gpu": anyValue}, nil, false},
		{"accepting a value takes any", nil, Set{"gpu": a100}, Set{"gpu": anyValue}, true},
		{"accepting a value takes only it", nil, Set{"gpu": a100}, Set{"gpu": h100}, false},
	}
	for _, tt := range tests {
		if got := CanMeet(tt.provides, tt.accepts, tt.requires); got != tt.want {
			t.Errorf("%s: CanMeet = %v, want %v", tt.name, got, tt.want)
		}
	}
}
