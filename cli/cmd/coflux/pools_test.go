package main

import (
	"reflect"
	"testing"

	"github.com/spf13/cobra"
)

func fieldOpsCmd(t *testing.T, args ...string) *cobra.Command {
	t.Helper()
	cmd := &cobra.Command{Use: "test"}
	cmd.Flags().StringArray("set", nil, "")
	cmd.Flags().StringArray("unset", nil, "")
	if err := cmd.ParseFlags(args); err != nil {
		t.Fatal(err)
	}
	return cmd
}

func TestSetAcceptsOldEngineHostNames(t *testing.T) {
	ops, err := collectFieldOps(fieldOpsCmd(t,
		"--set", "serverHost=old.example.com",
		"--set", "serverSecure=true",
	))
	if err != nil {
		t.Fatal(err)
	}
	launcher := applyOps(ops, true)["launcher"]
	want := map[string]any{"engineHost": "old.example.com", "engineSecure": true}
	if !reflect.DeepEqual(launcher, want) {
		t.Errorf("launcher = %v, want %v", launcher, want)
	}
}

func TestSetPrefersNewEngineHostName(t *testing.T) {
	ops, err := collectFieldOps(fieldOpsCmd(t,
		"--set", "engineHost=new.example.com",
		"--set", "serverHost=old.example.com",
	))
	if err != nil {
		t.Fatal(err)
	}
	launcher := applyOps(ops, true)["launcher"]
	want := map[string]any{"engineHost": "new.example.com"}
	if !reflect.DeepEqual(launcher, want) {
		t.Errorf("launcher = %v, want %v", launcher, want)
	}
}

func TestUnsetAcceptsOldEngineHostName(t *testing.T) {
	ops, err := collectFieldOps(fieldOpsCmd(t, "--unset", "serverHost"))
	if err != nil {
		t.Fatal(err)
	}
	launcher := applyOps(ops, true)["launcher"]
	want := map[string]any{"engineHost": nil}
	if !reflect.DeepEqual(launcher, want) {
		t.Errorf("launcher = %v, want %v", launcher, want)
	}
}

func TestSetNestsResourcesAndKeepsDotsInNames(t *testing.T) {
	ops, err := collectFieldOps(fieldOpsCmd(t,
		"--set", "resources.memory=1Gi",
		"--set", "resources.limits.memory=2Gi",
		"--set", "resources.limits.cpu=2",
		"--set", "annotations.prometheus.io/scrape=true",
	))
	if err != nil {
		t.Fatal(err)
	}
	launcher := applyOps(ops, true)["launcher"]
	want := map[string]any{
		"resources": map[string]any{
			"memory": "1Gi",
			"limits": map[string]any{"memory": "2Gi", "cpu": float64(2)},
		},
		"annotations": map[string]any{"prometheus.io/scrape": true},
	}
	if !reflect.DeepEqual(launcher, want) {
		t.Errorf("launcher = %v, want %v", launcher, want)
	}
}

func TestTOMLImportAcceptsOldEngineHostNames(t *testing.T) {
	got := tomlLauncherToAPI(map[string]any{
		"type":          "docker",
		"server_host":   "old.example.com",
		"server_secure": true,
	})
	want := map[string]any{"type": "docker", "engineHost": "old.example.com", "engineSecure": true}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("launcher = %v, want %v", got, want)
	}

	got = tomlLauncherToAPI(map[string]any{
		"engine_host": "new.example.com",
		"server_host": "old.example.com",
	})
	want = map[string]any{"engineHost": "new.example.com"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("launcher = %v, want %v", got, want)
	}
}

func TestTOMLExportUsesNewEngineHostNames(t *testing.T) {
	for _, launcher := range []map[string]any{
		{"engineHost": "example.com", "engineSecure": true},
		// From an engine that still sends the old names.
		{"serverHost": "example.com", "serverSecure": true},
	} {
		got := apiLauncherToTOML(launcher)
		want := map[string]any{"engine_host": "example.com", "engine_secure": true}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("apiLauncherToTOML(%v) = %v, want %v", launcher, got, want)
		}
	}
}
