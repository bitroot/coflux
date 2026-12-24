package main

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

func secretsEngine(t *testing.T) *enginetest.Engine {
	engine := enginetest.New(t)
	engine.Reply("POST", "/api/set_secrets", fixture(t, "set_secrets"))
	engine.Reply("POST", "/api/delete_secret", fixture(t, "delete_secret"))
	return engine
}

func TestSecretsSetSendsTheValueForEachWorkspacePattern(t *testing.T) {
	engine := secretsEngine(t)
	run := runCLIWith(t, engine, cliOptions{stdin: "s3cret\n"}, "secrets", "set", "api-key", "--workspaces", "default, development/*,")
	if run.err != nil {
		t.Fatal(run.err)
	}
	want := "Set secret 'api-key' (version 1) for 'default'.\nSet secret 'api-key' (version 1) for 'development/*'.\n"
	if run.stdout != want {
		t.Errorf("output = %q, want %q", run.stdout, want)
	}
	// A single trailing newline is dropped.
	body := engine.Only("POST", "/api/set_secrets").JSON(t)
	if want := map[string]any{"values": map[string]any{"api-key": "s3cret"}, "workspaces": []any{"default", "development/*"}}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}
}

func TestSecretsSetReadsTheValueFromWhereItsSaid(t *testing.T) {
	path := filepath.Join(t.TempDir(), "value")
	if err := os.WriteFile(path, []byte("line one\nline two\r\n"), 0600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		args  []string
		stdin string
		want  string
	}{
		{"standard input", nil, "a value", "a value"},
		{"standard input with two newlines", nil, "a value\n\n", "a value\n"},
		{"a file", []string{"--from-file", path}, "", "line one\nline two"},
		{"the environment", []string{"--from-env", "SECRET_FOR_TEST"}, "", "from env\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("SECRET_FOR_TEST", "from env\n")
			engine := secretsEngine(t)
			args := append([]string{"secrets", "set", "api-key", "--workspaces", "*"}, tt.args...)
			if run := runCLIWith(t, engine, cliOptions{stdin: tt.stdin}, args...); run.err != nil {
				t.Fatal(run.err)
			}
			if got := engine.Only("POST", "/api/set_secrets").JSON(t)["values"].(map[string]any)["api-key"]; got != tt.want {
				t.Errorf("value = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSecretsSetRefusesWhatIsntOneValue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "value")
	if err := os.WriteFile(path, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		args    []string
		stdin   string
		wantErr string
	}{
		{"no workspaces", []string{"api-key"}, "x", `required flag(s) "workspaces" not set`},
		{"empty workspaces", []string{"api-key", "--workspaces", " , "}, "x", "--workspaces can't be empty"},
		{"nothing given", []string{"api-key", "--workspaces", "*"}, "\n", "no value given"},
		{"two sources", []string{"api-key", "--workspaces", "*", "--from-env", "HOME", "--from-file", path}, "", "--from-env and --from-file can't both be given"},
		{"an unset variable", []string{"api-key", "--workspaces", "*", "--from-env", "COFLUX_TEST_UNSET_VARIABLE"}, "", "environment variable COFLUX_TEST_UNSET_VARIABLE is not set"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := secretsEngine(t)
			run := runCLIWith(t, engine, cliOptions{stdin: tt.stdin}, append([]string{"secrets", "set"}, tt.args...)...)
			if run.err == nil || run.err.Error() != tt.wantErr {
				t.Errorf("err = %v, want %q", run.err, tt.wantErr)
			}
			if len(engine.Requests()) != 0 {
				t.Errorf("asked the engine anyway")
			}
		})
	}
}

func TestSecretsSetReportsTheEnginesRefusal(t *testing.T) {
	engine := enginetest.New(t)
	engine.Fail("POST", "/api/set_secrets", http.StatusBadRequest, map[string]any{"error": "bad_request", "details": map[string]any{"values.bad name": "malformed", "workspaces": "invalid"}})
	run := runCLIWith(t, engine, cliOptions{stdin: "x"}, "secrets", "set", "bad name", "--workspaces", "a b")
	if want := "bad_request\n  values.bad name: malformed\n  workspaces: invalid"; run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v, want %q", run.err, want)
	}
}

func TestSecretsListShowsNamesNeverValues(t *testing.T) {
	engine := enginetest.New(t)
	secrets := fixture(t, "secrets")
	secrets["db@*"] = map[string]any{"name": "db", "workspaces": "*", "version": 3.0, "updatedAt": 1795984000.0,
		"updatedBy": map[string]any{"type": "user", "externalId": "u1"}}
	engine.Topic("secrets", secrets)

	got := lines(mustRunCLI(t, engine, "secrets", "list"))
	// By workspace pattern, then name.
	want := []string{
		"Name     Workspaces     Version  Updated                  By",
		"db       *              3        2026-11-29 20:26:40 UTC  user u1",
		"api-key  default        1        2026-11-29 20:38:35 UTC  -",
		"api-key  development/*  1        2026-11-29 20:38:35 UTC  -",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	var listed []map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "secrets", "list", "-o", "json")), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed) != 3 || listed[0]["name"] != "db" || listed[2]["workspaces"] != "development/*" {
		t.Errorf("output = %v", listed)
	}

	engine = enginetest.New(t)
	engine.Topic("secrets", map[string]any{})
	if got := mustRunCLI(t, engine, "secrets", "list"); got != "No secrets found.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestSecretsDeleteSaysWhereItWasDeletedFrom(t *testing.T) {
	engine := secretsEngine(t)
	if got := mustRunCLI(t, engine, "secrets", "delete", "api-key", "--workspaces", "default,staging"); got != "Deleted secret 'api-key' for 'default'.\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/delete_secret").JSON(t)
	if want := map[string]any{"name": "api-key", "workspaces": []any{"default", "staging"}}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	engine = enginetest.New(t)
	engine.Fail("POST", "/api/delete_secret", http.StatusNotFound, fixture(t, "error_not_found"))
	if run := runCLI(t, engine, "secrets", "delete", "nope", "--workspaces", "*"); run.err == nil || run.err.Error() != "not_found" {
		t.Errorf("err = %v", run.err)
	}
}
