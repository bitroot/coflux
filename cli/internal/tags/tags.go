// Package tags handles tag sets, which route work to workers by what the work
// requires and what workers provide and accept. Each key has a list of values,
// or any value, which is `true` in JSON. In what's required, `false` is no
// value, dropping a requirement that would otherwise be inherited.
package tags

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Values are a tag's values, or any value.
type Values struct {
	Any  bool
	List []string
}

// Set is tags by key.
type Set map[string]Values

func (v Values) MarshalJSON() ([]byte, error) {
	if v.Any {
		return []byte("true"), nil
	}
	if v.List == nil {
		return []byte("[]"), nil
	}
	return json.Marshal(v.List)
}

func (v *Values) UnmarshalJSON(data []byte) error {
	var raw any
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*v = valuesFrom(raw)
	return nil
}

func valuesFrom(raw any) Values {
	switch r := raw.(type) {
	case bool:
		if r {
			return Values{Any: true}
		}
		return Values{List: []string{}}
	case string:
		return Values{List: []string{r}}
	case []any:
		list := make([]string, 0, len(r))
		for _, item := range r {
			list = append(list, fmt.Sprintf("%v", item))
		}
		return Values{List: list}
	case []string:
		return Values{List: r}
	default:
		return Values{List: []string{}}
	}
}

// FromJSON reads a set that's already been decoded (as a map of whatever its
// values decoded to), or nil if it isn't one.
func FromJSON(raw any) Set {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	set := make(Set, len(m))
	for k, v := range m {
		set[k] = valuesFrom(v)
	}
	return set
}

// Parse reads tags as they're written in flags and config: `key:value`, with
// values separated by commas and entries by semicolons, or a bare `key` for
// any value.
func Parse(args []string) Set {
	set := make(Set)
	for _, arg := range args {
		for _, part := range strings.Split(arg, ";") {
			if part == "" {
				continue
			}
			key, values, ok := strings.Cut(part, ":")
			if !ok {
				set[key] = Values{Any: true}
				continue
			}
			existing := set[key]
			if existing.Any {
				continue
			}
			existing.List = append(existing.List, strings.Split(values, ",")...)
			set[key] = existing
		}
	}
	return set
}

// Format writes a set as it would be parsed, by key: `gpu:a100,h100 region`.
func (s Set) Format() string {
	keys := make([]string, 0, len(s))
	for k := range s {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		if s[k].Any {
			parts = append(parts, k)
		} else {
			parts = append(parts, k+":"+strings.Join(s[k].List, ","))
		}
	}
	return strings.Join(parts, " ")
}

func present(v Values, ok bool) bool {
	return ok && (v.Any || len(v.List) > 0)
}

func overlaps(a, b []string) bool {
	for _, x := range a {
		for _, y := range b {
			if x == y {
				return true
			}
		}
	}
	return false
}

// CanMeet is whether a worker that provides and accepts the given tags can run
// work that requires the others, as the engine decides it: a requirement for
// any value is met by the key with whatever value, but a key provided with any
// value meets only that; a key accepted with any value takes work that
// requires it with whatever value; and what's accepted has to be asked for.
func CanMeet(provides, accepts, requires Set) bool {
	for k, wanted := range requires {
		p, hasP := provides[k]
		a, hasA := accepts[k]
		switch {
		case wanted.Any:
			if !present(p, hasP) && !present(a, hasA) {
				return false
			}
		case a.Any:
		default:
			if !overlaps(wanted.List, p.List) && !overlaps(wanted.List, a.List) {
				return false
			}
		}
	}
	for k, accepted := range accepts {
		if !present(accepted, true) {
			continue
		}
		wanted, ok := requires[k]
		if !ok {
			return false
		}
		if !accepted.Any && !wanted.Any && !overlaps(wanted.List, accepted.List) {
			return false
		}
	}
	return true
}
