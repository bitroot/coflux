package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/enginetest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// cliRun is what running a command came to.
type cliRun struct {
	stdout string
	stderr string
	err    error
}

// cliOptions adjusts how a command is run.
type cliOptions struct {
	stdin   string
	timeout time.Duration
	// noDefaults leaves out the engine's host and the workspace, for a
	// command with flags of its own by those names.
	noDefaults bool
}

// runCLI runs the CLI in-process against a fake engine, as `coflux <args>`
// with the engine as its host and "default" as its workspace (either can be
// given again in args, which wins), and returns what it printed.
func runCLI(t *testing.T, engine *enginetest.Engine, args ...string) cliRun {
	t.Helper()
	return runCLIWith(t, engine, cliOptions{}, args...)
}

func runCLIWith(t *testing.T, engine *enginetest.Engine, opts cliOptions, args ...string) cliRun {
	t.Helper()
	isolate(t)
	resetCommands(rootCmd)
	viper.Reset()
	bindSettings()

	host := "127.0.0.1:1"
	if engine != nil {
		host = engine.Host()
	}
	full := []string{"--config", filepath.Join(t.TempDir(), "absent.toml")}
	if !opts.noDefaults {
		full = append(full, "--host", host, "--workspace", "default")
	}
	full = append(full, args...)
	rootCmd.SetArgs(full)

	timeout := opts.timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var run cliRun
	run.stdout, run.stderr = captureOutput(t, opts.stdin, func() {
		run.err = rootCmd.ExecuteContext(ctx)
	})
	return run
}

// mustRunCLI runs a command that's expected to succeed, and returns its
// standard output.
func mustRunCLI(t *testing.T, engine *enginetest.Engine, args ...string) string {
	t.Helper()
	run := runCLI(t, engine, args...)
	if run.err != nil {
		t.Fatalf("coflux %s: %v\nstderr: %s", strings.Join(args, " "), run.err, run.stderr)
	}
	return run.stdout
}

// isolated is the tests that have been isolated, which is done once for each.
var isolated = map[testing.TB]bool{}

// isolate keeps a command from reading or writing anything of the user's:
// their config, their Studio login, and the blob cache. What a test sets up
// after it (a login, say) lasts for the rest of the test.
func isolate(t *testing.T) {
	t.Helper()
	if isolated[t] {
		return
	}
	isolated[t] = true
	t.Cleanup(func() { delete(isolated, t) })
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	t.Setenv("TMPDIR", t.TempDir())
	for _, name := range []string{
		"COFLUX_CONFIG", "COFLUX_HOST", "COFLUX_TOKEN", "COFLUX_TEAM",
		"COFLUX_WORKSPACE", "COFLUX_OUTPUT", "COFLUX_SECURE", "COFLUX_STUDIO_URL",
	} {
		t.Setenv(name, "")
	}
}

// resetCommands puts every flag back to its default, and forgets the last
// run's context, since the commands are package-level and keep what the last
// run set.
func resetCommands(cmd *cobra.Command) {
	// Cobra hands a command the root's context only when it has none.
	cmd.SetContext(nil)
	reset := func(f *pflag.Flag) {
		if slice, ok := f.Value.(pflag.SliceValue); ok {
			_ = slice.Replace(nil)
		} else {
			_ = f.Value.Set(f.DefValue)
		}
		f.Changed = false
	}
	cmd.Flags().VisitAll(reset)
	cmd.PersistentFlags().VisitAll(reset)
	for _, child := range cmd.Commands() {
		resetCommands(child)
	}
}

// captureOutput runs fn with standard output and error going to pipes (and
// standard input coming from stdin), and returns what was written.
func captureOutput(t *testing.T, stdin string, fn func()) (string, string) {
	t.Helper()
	oldOut, oldErr, oldIn := os.Stdout, os.Stderr, os.Stdin
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = io.WriteString(inW, stdin)
		_ = inW.Close()
	}()

	var stdout, stderr bytes.Buffer
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(&stdout, outR); done <- struct{}{} }()
	go func() { _, _ = io.Copy(&stderr, errR); done <- struct{}{} }()

	os.Stdout, os.Stderr, os.Stdin = outW, errW, inR
	defer func() {
		os.Stdout, os.Stderr, os.Stdin = oldOut, oldErr, oldIn
	}()
	fn()
	_ = outW.Close()
	_ = errW.Close()
	<-done
	<-done
	_ = inR.Close()
	return stdout.String(), stderr.String()
}

// fixture is a response captured from a real engine (testdata/engine).
func fixture(t *testing.T, name string) map[string]any {
	t.Helper()
	value, ok := enginetest.LoadJSON(t, filepath.Join("testdata", "engine", name+".json")).(map[string]any)
	if !ok {
		t.Fatalf("fixture %s isn't an object", name)
	}
	return value
}

// lines splits output into lines, without trailing spaces.
func lines(output string) []string {
	var result []string
	for _, line := range strings.Split(strings.TrimRight(output, "\n"), "\n") {
		result = append(result, strings.TrimRight(line, " "))
	}
	return result
}

// capturedWorkspace is the default workspace's id in the captured fixtures.
const capturedWorkspace = "W9Sw"

// capturedEngine is a fake engine with the workspaces the fixtures were
// captured in.
func capturedEngine(t *testing.T) *enginetest.Engine {
	t.Helper()
	engine := enginetest.New(t)
	engine.Topic("workspaces", fixture(t, "workspaces"))
	return engine
}
