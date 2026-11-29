package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/adapter"
	"github.com/bitroot/coflux/cli/internal/config"
	"github.com/bitroot/coflux/cli/internal/enginetest"
)

func TestValidateModuleName(t *testing.T) {
	for _, name := range []string{"myapp", "myapp.workflows", "_private", "A1.b2"} {
		if err := validateModuleName(name); err != nil {
			t.Errorf("%q: unexpected error: %v", name, err)
		}
	}

	cases := map[string]string{
		"myapp.*":          "patterns aren't needed",
		"*":                "patterns aren't needed",
		"myapp.py":         "is a file",
		"./myapp/flows.py": "is a file",
		"coflux.toml":      "is a file",
		"README.md":        "is a file",
		"myapp/workflows":  "is a file",
		"1abc":             "is not a module name",
		"my-app":           "is not a module name",
		"myapp..workflows": "is not a module name",
		"myapp.workflows.": "is not a module name",
		"":                 "is not a module name",
	}
	for name, want := range cases {
		err := validateModuleName(name)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: want error containing %q, got %v", name, want, err)
		}
	}
}

func TestResolveModules(t *testing.T) {
	cfg := &config.Config{}
	cfg.Worker.Modules = []string{"configured"}

	if got, err := resolveModules([]string{"given"}, false, cfg); err != nil || strings.Join(got, ",") != "given" {
		t.Errorf("arguments should win: got %v, %v", got, err)
	}
	if got, err := resolveModules(nil, false, cfg); err != nil || strings.Join(got, ",") != "configured" {
		t.Errorf("config should be the fallback: got %v, %v", got, err)
	}
	if got, err := resolveModules(nil, false, &config.Config{}); err != nil || got != nil {
		t.Errorf("nothing configured should mean all (nil): got %v, %v", got, err)
	}
	if got, err := resolveModules(nil, true, cfg); err != nil || got != nil {
		t.Errorf("--all-modules should override config: got %v, %v", got, err)
	}
	if _, err := resolveModules([]string{"given"}, true, cfg); err == nil {
		t.Error("--all-modules with arguments should be an error")
	}
	if _, err := resolveModules([]string{"bad.py"}, false, cfg); err == nil {
		t.Error("an invalid argument should be an error")
	}
	cfg.Worker.Modules = []string{"bad.py"}
	if _, err := resolveModules(nil, false, cfg); err == nil {
		t.Error("an invalid configured module should be an error")
	}
}

// fill sets every field of v (a pointer to a struct) to a value that's not
// its zero, recursively, so that what's carried over can be told from what
// isn't.
func fill(v reflect.Value, next *int) {
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), next)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			fill(v.Field(i), next)
		}
	case reflect.String:
		*next++
		v.SetString(fmt.Sprintf("s%d", *next))
	case reflect.Int, reflect.Int64:
		*next++
		v.SetInt(int64(*next))
	case reflect.Float64:
		*next++
		v.SetFloat(float64(*next))
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Slice:
		item := reflect.New(v.Type().Elem()).Elem()
		fill(item, next)
		v.Set(reflect.Append(reflect.MakeSlice(v.Type(), 0, 1), item))
	case reflect.Map:
		*next++
		item := reflect.New(v.Type().Elem()).Elem()
		fill(item, next)
		v.Set(reflect.MakeMap(v.Type()))
		v.SetMapIndex(reflect.ValueOf(fmt.Sprintf("k%d", *next)), item)
	case reflect.Interface:
		// WaitFor, Memo and the params of cache, defer and concurrency:
		// a list of parameter indexes.
		*next++
		v.Set(reflect.ValueOf([]any{float64(*next)}))
	}
}

// leaves lists the non-empty values in v, as JSON would encode them.
func leaves(v any) []string {
	data, _ := json.Marshal(v)
	var decoded any
	_ = json.Unmarshal(data, &decoded)
	var out []string
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			for _, item := range v {
				walk(item)
			}
		case []any:
			for _, item := range v {
				walk(item)
			}
		case nil:
		default:
			out = append(out, fmt.Sprint(v))
		}
	}
	walk(decoded)
	return out
}

// Every setting an adapter reports for a workflow has to reach the engine
// when it's registered with `manifests register`, as it does when a worker
// registers it. A field added to TargetDefinition fails this until it's
// carried, or listed here as not part of a definition.
func TestRegisteredManifestsCarryEveryWorkflowSetting(t *testing.T) {
	notInDefinition := map[string]bool{
		"Module": true, // the key the definition is under
		"Name":   true, // likewise
		"Type":   true, // only workflows are registered
		"IsStub": true, // a stub is hosted elsewhere, and isn't described by its definition
	}

	var target adapter.TargetDefinition
	next := 0
	fill(reflect.ValueOf(&target).Elem(), &next)
	target.Type = "workflow"
	manifests := buildManifests(&adapter.DiscoveryManifest{Targets: []adapter.TargetDefinition{target}})
	def, _ := manifests[target.Module][target.Name].(map[string]any)
	if def == nil {
		t.Fatalf("no definition for %s/%s in %v", target.Module, target.Name, manifests)
	}

	typ := reflect.TypeOf(target)
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if notInDefinition[field.Name] {
			continue
		}
		key := strings.ToLower(field.Name[:1]) + field.Name[1:]
		got, ok := def[key]
		if !ok || got == nil {
			t.Errorf("%s isn't carried (no %q in the definition)", field.Name, key)
			continue
		}
		// Each value set on the field arrives somewhere under its key.
		want := leaves(reflect.ValueOf(target).Field(i).Interface())
		have := leaves(got)
		for _, value := range want {
			if !slices.Contains(have, value) {
				t.Errorf("%s: %s is lost (definition has %v)", field.Name, value, got)
			}
		}
	}
}

func TestRegisteredStreamsAreAsTheEngineReadsThem(t *testing.T) {
	buffer, timeout := 5, 1000
	tests := []struct {
		name    string
		streams *adapter.StreamsConfig
		want    any
	}{
		{"none", nil, nil},
		{"a buffer and a timeout", &adapter.StreamsConfig{Buffer: &buffer, TimeoutMs: &timeout}, map[string]any{"buffer": &buffer, "timeout_ms": 1000}},
		// Unbounded is said with a null buffer, which is not the same as
		// saying nothing.
		{"unbounded", &adapter.StreamsConfig{}, map[string]any{"buffer": (*int)(nil)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manifests := buildManifests(&adapter.DiscoveryManifest{Targets: []adapter.TargetDefinition{
				{Module: "m", Name: "w", Type: "workflow", Streams: tt.streams},
			}})
			got := manifests["m"]["w"].(map[string]any)["streams"]
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("streams = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestOnlyWorkflowsAreRegistered(t *testing.T) {
	manifests := buildManifests(&adapter.DiscoveryManifest{Targets: []adapter.TargetDefinition{
		{Module: "m", Name: "w", Type: "workflow"},
		{Module: "m", Name: "t", Type: "task"},
		{Module: "other", Name: "t", Type: "task"},
	}})
	if len(manifests) != 1 || len(manifests["m"]) != 1 || manifests["m"]["w"] == nil {
		t.Errorf("manifests = %v", manifests)
	}
	def := manifests["m"]["w"].(map[string]any)
	// What the engine requires of every definition, even one with nothing set.
	if !reflect.DeepEqual(def["waitFor"], []int{}) || def["delayMs"] != 0 || !reflect.DeepEqual(def["parameters"], []map[string]any{}) {
		t.Errorf("definition = %v", def)
	}
}

// fakeAdapter writes a stand-in for an adapter's command that records its
// arguments and reports the given discovery manifest, and returns the
// --adapter value for it and where the arguments go.
func fakeAdapter(t *testing.T, manifest string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "manifest.json")
	argsPath := filepath.Join(dir, "args")
	script := filepath.Join(dir, "adapter.sh")
	if err := os.WriteFile(manifestPath, []byte(manifest), 0644); err != nil {
		t.Fatal(err)
	}
	content := fmt.Sprintf("#!/bin/sh\necho \"$@\" > %q\ncat %q\n", argsPath, manifestPath)
	if err := os.WriteFile(script, []byte(content), 0755); err != nil {
		t.Fatal(err)
	}
	return "sh," + script, argsPath
}

// discovered is a discovery manifest as an adapter writes it.
const discovered = `{"targets": [
  {"module": "app.flows", "name": "train", "type": "workflow",
   "parameters": [{"name": "x"}, {"name": "y", "default": "2", "annotation": "int"}],
   "retries": {"limit": 3, "backoff_min_ms": 1000, "backoff_max_ms": 5000},
   "cache": {"params": true, "max_age_ms": 60000},
   "streams": {"buffer": 5, "timeout_ms": 1000},
   "timeout_ms": 30000, "delay_ms": 500, "requires": {"gpu": ["A100"]}},
  {"module": "app.flows", "name": "helper", "type": "task", "parameters": []},
  {"module": "app.other", "name": "report", "type": "workflow", "parameters": [], "instruction": "Summarise"}
]}`

func TestManifestsDiscoverListsWorkflows(t *testing.T) {
	adapterFlag, argsPath := fakeAdapter(t, discovered)
	got := mustRunCLI(t, nil, "manifests", "discover", "--adapter", adapterFlag, "app.flows", "app.other")
	if got != "app.flows/train\napp.other/report\n" {
		t.Errorf("output = %q", got)
	}
	if args, _ := os.ReadFile(argsPath); string(args) != "discover app.flows app.other\n" {
		t.Errorf("adapter given %q", args)
	}

	var parsed struct {
		Targets []adapter.TargetDefinition `json:"targets"`
	}
	if err := json.Unmarshal([]byte(mustRunCLI(t, nil, "manifests", "discover", "--adapter", adapterFlag, "-o", "json")), &parsed); err != nil {
		t.Fatal(err)
	}
	if len(parsed.Targets) != 2 || parsed.Targets[0].Streams == nil || *parsed.Targets[0].Streams.TimeoutMs != 1000 {
		t.Errorf("targets = %+v", parsed.Targets)
	}
	if args, _ := os.ReadFile(argsPath); string(args) != "discover\n" {
		t.Errorf("adapter given %q, want no modules for all of them", args)
	}

	adapterFlag, _ = fakeAdapter(t, `{"targets": []}`)
	if got := mustRunCLI(t, nil, "manifests", "discover", "--adapter", adapterFlag); got != "No workflows discovered.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestManifestsDiscoverNeedsAnAdapterAndModuleNames(t *testing.T) {
	if run := runCLI(t, nil, "manifests", "discover"); run.err == nil || !strings.HasPrefix(run.err.Error(), "no adapter configured") {
		t.Errorf("err = %v", run.err)
	}
	adapterFlag, argsPath := fakeAdapter(t, discovered)
	if run := runCLI(t, nil, "manifests", "discover", "--adapter", adapterFlag, "app/flows.py"); run.err == nil || !strings.Contains(run.err.Error(), "is a file") {
		t.Errorf("err = %v", run.err)
	}
	if _, err := os.Stat(argsPath); err == nil {
		t.Errorf("ran the adapter anyway")
	}
	failing := filepath.Join(t.TempDir(), "fail.sh")
	if err := os.WriteFile(failing, []byte("#!/bin/sh\necho 'ImportError: app' >&2\nexit 1\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if run := runCLI(t, nil, "manifests", "discover", "--adapter", "sh,"+failing); run.err == nil || run.err.Error() != "discovery failed: discovery failed: ImportError: app" {
		t.Errorf("err = %v", run.err)
	}
}

func TestManifestsRegisterSendsWhatAWorkerWould(t *testing.T) {
	engine := capturedEngine(t)
	engine.Handle("POST", "/api/register_manifests", enginetest.Response{Status: http.StatusNoContent})
	adapterFlag, _ := fakeAdapter(t, discovered)

	if got := mustRunCLI(t, engine, "manifests", "register", "--adapter", adapterFlag); got != "Manifest(s) registered.\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/register_manifests").JSON(t)
	want := map[string]any{
		"workspaceId": capturedWorkspace,
		"manifests": map[string]any{
			"app.flows": map[string]any{
				"train": map[string]any{
					"parameters": []any{
						map[string]any{"name": "x"},
						map[string]any{"name": "y", "default": "2", "annotation": "int"},
					},
					"waitFor":     []any{},
					"cache":       map[string]any{"params": true, "maxAgeMs": float64(60000), "namespace": nil, "version": nil},
					"defer":       nil,
					"delayMs":     float64(500),
					"retries":     map[string]any{"limit": float64(3), "backoffMinMs": float64(1000), "backoffMaxMs": float64(5000)},
					"recurrent":   false,
					"timeoutMs":   float64(30000),
					"requires":    map[string]any{"gpu": []any{"A100"}},
					"instruction": nil,
					"memo":        nil,
					"streams":     map[string]any{"buffer": float64(5), "timeout_ms": float64(1000)},
					"concurrency": nil,
				},
			},
			"app.other": map[string]any{
				"report": map[string]any{
					"parameters": []any{}, "waitFor": []any{}, "cache": nil, "defer": nil, "delayMs": float64(0),
					"retries": nil, "recurrent": false, "timeoutMs": float64(0), "requires": nil,
					"instruction": "Summarise", "memo": nil, "streams": nil, "concurrency": nil,
				},
			},
		},
	}
	if !reflect.DeepEqual(body, want) {
		got, _ := json.MarshalIndent(body, "", "  ")
		t.Errorf("request:\n%s", got)
	}
}

func TestManifestsRegisterReportsTheEnginesRefusal(t *testing.T) {
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/register_manifests", http.StatusBadRequest,
		map[string]any{"error": "bad_request", "details": map[string]any{"manifests": map[string]any{"app.flows": map[string]any{"train": "invalid_name"}}}})
	adapterFlag, _ := fakeAdapter(t, discovered)
	run := runCLI(t, engine, "manifests", "register", "--adapter", adapterFlag)
	if want := "failed to register manifests: bad_request\n  manifests.app.flows.train: not a valid name"; run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v, want %q", run.err, want)
	}
}

func TestManifestsInspectListsModulesAndTheirWorkflows(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/manifests", fixture(t, "manifests"))
	got := plainText(mustRunCLI(t, engine, "manifests", "inspect"))
	if want := "test\n  asks\n  main  (x, y)\n"; got != want {
		t.Errorf("output = %q, want %q", got, want)
	}

	var manifests map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "manifests", "inspect", "-o", "json")), &manifests); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(manifests, fixture(t, "manifests")) {
		t.Errorf("output = %v", manifests)
	}

	engine = capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/manifests", map[string]any{})
	if got := plainText(mustRunCLI(t, engine, "manifests", "inspect")); got != "No modules registered.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestManifestsArchive(t *testing.T) {
	engine := capturedEngine(t)
	engine.Handle("POST", "/api/archive_module", enginetest.Response{Status: http.StatusNoContent})
	if got := mustRunCLI(t, engine, "manifests", "archive", "test"); got != "Archived module 'test'.\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/archive_module").JSON(t)
	if want := map[string]any{"workspaceId": capturedWorkspace, "moduleName": "test"}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}
}
