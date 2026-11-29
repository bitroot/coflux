package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
)

func readConfig(t *testing.T) map[string]any {
	t.Helper()
	var config map[string]any
	if _, err := toml.DecodeFile("coflux.toml", &config); err != nil {
		t.Fatal(err)
	}
	return config
}

func TestSetupWritesWhatItsGiven(t *testing.T) {
	t.Chdir(t.TempDir())
	run := runCLIWith(t, nil, cliOptions{noDefaults: true},
		"setup", "--host", "example.com:7777", "--workspace", "dev/ann", "--adapter", "uv run python -m coflux")
	if run.err != nil {
		t.Fatal(run.err)
	}
	want := map[string]any{
		"host": "example.com:7777", "workspace": "dev/ann",
		"worker": map[string]any{"adapter": []any{"uv", "run", "python", "-m", "coflux"}},
	}
	if got := readConfig(t); !reflect.DeepEqual(got, want) {
		t.Errorf("config = %v, want %v", got, want)
	}
	wd, _ := os.Getwd()
	if !strings.Contains(run.stdout, "Configuration written to '"+filepath.Join(wd, "coflux.toml")+"'.") {
		t.Errorf("output = %q", run.stdout)
	}
}

func TestSetupKeepsWhatTheConfigAlreadyHas(t *testing.T) {
	t.Chdir(t.TempDir())
	existing := "host = \"old:1\"\nworkspace = \"old\"\nlog_level = \"debug\"\n\n[worker]\nadapter = [\"python\", \"-m\", \"coflux\"]\nconcurrency = 3\n"
	if err := os.WriteFile("coflux.toml", []byte(existing), 0644); err != nil {
		t.Fatal(err)
	}
	// Pressing enter at each prompt takes what's there.
	run := runCLIWith(t, nil, cliOptions{noDefaults: true, stdin: "\n\n"}, "setup")
	if run.err != nil {
		t.Fatal(run.err)
	}
	want := map[string]any{
		"host": "old:1", "workspace": "old", "log_level": "debug",
		"worker": map[string]any{"adapter": []any{"python", "-m", "coflux"}, "concurrency": int64(3)},
	}
	if got := readConfig(t); !reflect.DeepEqual(got, want) {
		t.Errorf("config = %v, want %v", got, want)
	}
	if !strings.Contains(run.stdout, "Host [old:1]: ") || !strings.Contains(run.stdout, `Using existing adapter: ["python", "-m", "coflux"]`) {
		t.Errorf("output = %q", run.stdout)
	}
}

func TestSetupDetectsAVirtualEnvironment(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.MkdirAll(".venv/bin", 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(".venv/bin/python", nil, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("poetry.lock", nil, 0644); err != nil {
		t.Fatal(err)
	}

	run := runCLIWith(t, nil, cliOptions{noDefaults: true}, "setup", "--host", "h:1", "--workspace", "w", "--detect")
	if run.err != nil {
		t.Fatal(run.err)
	}
	if got := readConfig(t)["worker"]; !reflect.DeepEqual(got, map[string]any{"adapter": []any{".venv/bin/python", "-m", "coflux"}}) {
		t.Errorf("worker = %v", got)
	}
	if !strings.Contains(run.stdout, "Detected: Python (.venv/)") {
		t.Errorf("output = %q", run.stdout)
	}

	// Declining what's detected asks for a command instead.
	if err := os.Remove("coflux.toml"); err != nil {
		t.Fatal(err)
	}
	run = runCLIWith(t, nil, cliOptions{noDefaults: true, stdin: "n\nmy-adapter --flag\n"}, "setup", "--host", "h:1", "--workspace", "w")
	if run.err != nil {
		t.Fatal(run.err)
	}
	if got := readConfig(t)["worker"]; !reflect.DeepEqual(got, map[string]any{"adapter": []any{"my-adapter", "--flag"}}) {
		t.Errorf("worker = %v", got)
	}
}

func TestDetectAdaptersPrefersAnExplicitEnvironment(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, path := range []string{"venv/bin/python", "uv.lock"} {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0755); err != nil {
			t.Fatal(err)
		}
	}
	detections := detectAdapters()
	if len(detections) < 2 || detections[0].Name != "Python (venv/)" || detections[1].Name != "Python (uv)" {
		t.Errorf("detections = %+v", detections)
	}
}
