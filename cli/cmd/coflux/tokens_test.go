package main

import (
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

func tokensEngine(t *testing.T) *enginetest.Engine {
	engine := enginetest.New(t)
	tokens := fixture(t, "tokens")
	tokens["tOld"] = map[string]any{"externalId": "tOld", "name": nil, "workspaces": nil, "createdAt": 1795000000.0,
		"expiresAt": float64(time.Now().Add(-time.Hour).Unix())}
	engine.Topic("tokens", tokens)
	engine.Reply("POST", "/api/create_token", map[string]any{"token": "cflx_secret", "tokenId": 2, "externalId": "tNew"})
	engine.Handle("POST", "/api/revoke_token", enginetest.Response{Status: http.StatusNoContent})
	return engine
}

func TestTokensListShowsEachToken(t *testing.T) {
	engine := tokensEngine(t)
	got := lines(mustRunCLI(t, engine, "tokens", "list"))
	// Oldest first.
	want := []string{
		"ID            Name       Created                  Status   Workspaces",
		"tOld          (unnamed)  2026-11-18 11:06:40 UTC  expired  (all)",
		"cjZMBh6v5wfX  ci         2026-11-29 20:38:35 UTC  active   development/*",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output = %q, want %q", got, want)
	}

	engine = enginetest.New(t)
	engine.Topic("tokens", map[string]any{})
	if got := mustRunCLI(t, engine, "tokens", "list"); got != "No tokens found.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestTokensCreateShowsTheTokenOnce(t *testing.T) {
	engine := tokensEngine(t)
	got := mustRunCLI(t, engine, "tokens", "create", "--name", "ci", "--workspaces", "development/*, staging")
	want := "Token created successfully.\n\nToken: cflx_secret\nWorkspaces: development/*, staging\n\nCopy this now, it won't be shown again.\n"
	if got != want {
		t.Errorf("output = %q, want %q", got, want)
	}
	body := engine.Only("POST", "/api/create_token").JSON(t)
	if want := map[string]any{"name": "ci", "workspaces": []any{"development/*", "staging"}}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	engine = tokensEngine(t)
	if got := mustRunCLI(t, engine, "tokens", "create"); got != "Token created successfully.\n\nToken: cflx_secret\nWorkspaces: (all)\n\nCopy this now, it won't be shown again.\n" {
		t.Errorf("output = %q", got)
	}
	if body := engine.Only("POST", "/api/create_token").JSON(t); len(body) != 0 {
		t.Errorf("request = %v, want nothing, for the creator's own access", body)
	}
}

func TestTokensCreateReportsTheEnginesRefusal(t *testing.T) {
	engine := tokensEngine(t)
	engine.Fail("POST", "/api/create_token", http.StatusForbidden, map[string]any{"error": "forbidden", "message": "Cannot create token with broader access than your own"})
	if run := runCLI(t, engine, "tokens", "create", "--workspaces", "*"); run.err == nil || run.err.Error() != "forbidden: Cannot create token with broader access than your own" {
		t.Errorf("err = %v", run.err)
	}
}

func TestTokensRevoke(t *testing.T) {
	engine := tokensEngine(t)
	if got := mustRunCLI(t, engine, "tokens", "revoke", "cjZMBh6v5wfX"); got != "Token 'cjZMBh6v5wfX' has been revoked.\n" {
		t.Errorf("output = %q", got)
	}
	if body := engine.Only("POST", "/api/revoke_token").JSON(t); !reflect.DeepEqual(body, map[string]any{"externalId": "cjZMBh6v5wfX"}) {
		t.Errorf("request = %v", body)
	}

	engine = tokensEngine(t)
	if run := runCLI(t, engine, "tokens", "revoke", "nope"); run.err == nil || run.err.Error() != "token 'nope' not found" {
		t.Errorf("err = %v", run.err)
	}
	if len(engine.Received("POST", "/api/revoke_token")) != 0 {
		t.Errorf("revoked anyway")
	}
}
