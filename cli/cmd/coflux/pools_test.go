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
		"annotations": map[string]any{"prometheus.io/scrape": "true"},
	}
	if !reflect.DeepEqual(launcher, want) {
		t.Errorf("launcher = %v, want %v", launcher, want)
	}
}

func TestUnsetNamesOneKeyOfAMap(t *testing.T) {
	ops, err := collectFieldOps(fieldOpsCmd(t,
		"--unset", "labels.team",
		"--unset", "resources.limits.memory",
		"--set", "resources.memory=1Gi",
	))
	if err != nil {
		t.Fatal(err)
	}
	launcher := applyOps(ops, true)["launcher"]
	want := map[string]any{
		"labels": map[string]any{"team": nil},
		"resources": map[string]any{
			"memory": "1Gi",
			"limits": map[string]any{"memory": nil},
		},
	}
	if !reflect.DeepEqual(launcher, want) {
		t.Errorf("launcher = %v, want %v", launcher, want)
	}
}

func TestSetKeepsVariablesAndLabelsAsText(t *testing.T) {
	ops, err := collectFieldOps(fieldOpsCmd(t,
		"--set", "env.PORT=8080",
		"--set", "env.DEBUG=true",
		"--set", "labels.tier=1",
		"--set", "concurrency=4",
	))
	if err != nil {
		t.Fatal(err)
	}
	launcher := applyOps(ops, true)["launcher"]
	want := map[string]any{
		"env":         map[string]any{"PORT": "8080", "DEBUG": "true"},
		"labels":      map[string]any{"tier": "1"},
		"concurrency": float64(4),
	}
	if !reflect.DeepEqual(launcher, want) {
		t.Errorf("launcher = %v, want %v", launcher, want)
	}
}

func TestWorkerRowsSayWhatALiveWorkerIsWaitingOn(t *testing.T) {
	rows := buildWorkerRows(map[string]any{
		"waiting": map[string]any{
			"startingAt": float64(1), "startedAt": float64(3),
			"detail": "ErrImagePull: failed to pull\nand unpack",
		},
		"failed": map[string]any{
			"startingAt": float64(1), "startedAt": float64(2), "deactivatedAt": float64(2),
			"error": "image_pull_error", "detail": "ErrImagePull: failed to pull",
		},
	})
	got := [][2]string{{rows[0].status, rows[0].error}, {rows[1].status, rows[1].error}}
	want := [][2]string{{"started", "ErrImagePull: failed to pull"}, {"failed", "image_pull_error"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("rows = %v, want %v", got, want)
	}
}

func TestModulesReadFromAFileAreListed(t *testing.T) {
	got := getAnySlice(map[string]any{"modules": []string{"a", "b"}}, "modules")
	if want := []any{"a", "b"}; !reflect.DeepEqual(got, want) {
		t.Errorf("modules = %v, want %v", got, want)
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
