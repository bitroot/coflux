package main

import (
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/auth"
	"github.com/bitroot/coflux/cli/internal/enginetest"
)

// fakeStudio is a stand-in for Studio, used as the CLI's Studio for the
// rest of the test.
func fakeStudio(t *testing.T) *enginetest.Engine {
	t.Helper()
	isolate(t)
	studio := enginetest.New(t)
	t.Setenv("COFLUX_STUDIO_URL", "http://"+studio.Host())
	return studio
}

func loggedIn(t *testing.T, studio *enginetest.Engine) {
	t.Helper()
	if err := auth.SaveCredentials("http://"+studio.Host(), &auth.Credentials{DeviceToken: "device-token", UserID: "u1"}); err != nil {
		t.Fatal(err)
	}
}

func TestLoginKeepsTheDeviceTokenStudioGives(t *testing.T) {
	studio := fakeStudio(t)
	studio.Reply("POST", "/api/auth/device", map[string]any{"device_code": "dc", "verification_uri": "http://studio/verify", "expires_in": 60, "interval": 1})
	studio.Reply("POST", "/api/auth/device/token", map[string]any{"access_token": "device-token", "user_email": "ann@example.com", "user_id": "u1"})

	out := mustRunCLI(t, nil, "login", "--no-browser")
	url := "http://" + studio.Host()
	if !strings.HasPrefix(out, "Starting authentication with Coflux Studio at "+url+"...\n") ||
		!strings.Contains(out, "  http://studio/verify\n") ||
		!strings.HasSuffix(out, "Authentication successful! Logged in as ann@example.com\n") {
		t.Errorf("output = %q", out)
	}
	if body := studio.Only("POST", "/api/auth/device/token").JSON(t); body["device_code"] != "dc" {
		t.Errorf("polled with %v", body)
	}
	creds, err := auth.LoadCredentials(url)
	if err != nil || creds == nil || creds.DeviceToken != "device-token" {
		t.Errorf("credentials = %+v, %v", creds, err)
	}
}

func TestLoginThatStudioRefusesIsAnError(t *testing.T) {
	studio := fakeStudio(t)
	studio.Reply("POST", "/api/auth/device", map[string]any{"device_code": "dc", "verification_uri": "v", "expires_in": 60, "interval": 1})
	studio.Fail("POST", "/api/auth/device/token", http.StatusBadRequest, map[string]any{"error": "access_denied", "error_description": "no"})
	if run := runCLI(t, nil, "login", "--no-browser"); run.err == nil || run.err.Error() != "authentication failed: access_denied: no" {
		t.Errorf("err = %v", run.err)
	}

	studio = fakeStudio(t)
	studio.Fail("POST", "/api/auth/device", http.StatusServiceUnavailable, map[string]any{"error": "down"})
	if run := runCLI(t, nil, "login", "--no-browser"); run.err == nil || !strings.HasPrefix(run.err.Error(), "failed to start authentication") {
		t.Errorf("err = %v", run.err)
	}
}

func TestLogoutForgetsTheLoginAndHasStudioRevokeIt(t *testing.T) {
	studio := fakeStudio(t)
	loggedIn(t, studio)
	studio.Handle("POST", "/api/auth/device/revoke", enginetest.Response{Status: http.StatusNoContent})
	url := "http://" + studio.Host()

	if got := mustRunCLI(t, nil, "logout"); got != "Logged out of Studio at "+url+".\n" {
		t.Errorf("output = %q", got)
	}
	if got := studio.Only("POST", "/api/auth/device/revoke").Header.Get("Authorization"); got != "Bearer device-token" {
		t.Errorf("revoked with %q", got)
	}
	if creds, _ := auth.LoadCredentials(url); creds != nil {
		t.Errorf("still logged in: %+v", creds)
	}
	if got := mustRunCLI(t, nil, "logout"); got != "Not logged in to Studio at "+url+".\n" {
		t.Errorf("output = %q", got)
	}
}

func TestLogoutWhenStudioCantBeToldStillForgets(t *testing.T) {
	studio := fakeStudio(t)
	loggedIn(t, studio)
	studio.Fail("POST", "/api/auth/device/revoke", http.StatusInternalServerError, map[string]any{})

	out := mustRunCLI(t, nil, "logout", "--all")
	if !strings.Contains(out, "Logged out of Studio at ") || !strings.Contains(out, "It couldn't be told (unexpected response: 500)") {
		t.Errorf("output = %q", out)
	}
	if got := mustRunCLI(t, nil, "logout", "--all"); got != "Not logged in to any Studio.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestAGivenTokenIsSentToTheEngine(t *testing.T) {
	engine := capturedEngine(t)
	mustRunCLI(t, engine, "workspaces", "list", "--token", "t0k")
	if got := engine.Only("GET", "/topics/workspaces").Header.Get("Authorization"); got != "Bearer t0k" {
		t.Errorf("Authorization = %q", got)
	}
}

func TestATeamsTokenComesFromStudio(t *testing.T) {
	studio := fakeStudio(t)
	loggedIn(t, studio)
	studio.Reply("POST", "/api/auth/project-token", map[string]any{"token": "project-jwt", "expiresIn": 3600})
	engine := capturedEngine(t)

	mustRunCLI(t, engine, "workspaces", "list", "--team", "acme")
	if got := engine.Only("GET", "/topics/workspaces").Header.Get("Authorization"); got != "Bearer project-jwt" {
		t.Errorf("Authorization = %q", got)
	}
	request := studio.Only("POST", "/api/auth/project-token")
	if want := map[string]any{"team": "acme", "host": engine.Host()}; !reflect.DeepEqual(request.JSON(t), want) {
		t.Errorf("asked Studio for %v, want %v", request.JSON(t), want)
	}
	if got := request.Header.Get("Authorization"); got != "Bearer device-token" {
		t.Errorf("asked Studio with %q", got)
	}

	// The token is kept until it's near its expiry.
	mustRunCLI(t, engine, "workspaces", "list", "--team", "acme")
	if got := len(studio.Received("POST", "/api/auth/project-token")); got != 1 {
		t.Errorf("asked Studio %d times", got)
	}
}

func TestATeamsTokenThatStudioWontGiveIsAnError(t *testing.T) {
	tests := []struct {
		name     string
		loggedIn bool
		status   int
		body     map[string]any
		wantErr  string
	}{
		{"not logged in", false, 0, nil, "not logged in to Studio at %s (run 'coflux login' to authenticate)"},
		{"an expired login", true, http.StatusUnauthorized, map[string]any{}, "the login to Studio at %s is invalid or has expired (run 'coflux login' to authenticate)"},
		{"refused", true, http.StatusForbidden, map[string]any{"error": "not_member", "error_description": "not a member of acme"},
			"Studio at %s gave no token for team acme at %s: "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			studio := fakeStudio(t)
			if tt.loggedIn {
				loggedIn(t, studio)
			}
			if tt.status != 0 {
				studio.Fail("POST", "/api/auth/project-token", tt.status, tt.body)
			}
			engine := capturedEngine(t)
			run := runCLI(t, engine, "workspaces", "list", "--team", "acme")
			want := strings.ReplaceAll(tt.wantErr, "%s", "http://"+studio.Host())
			if strings.Count(tt.wantErr, "%s") == 2 {
				want = strings.Replace(strings.Replace(tt.wantErr, "%s", "http://"+studio.Host(), 1), "%s", engine.Host(), 1)
			}
			if run.err == nil || !strings.HasPrefix(run.err.Error(), want) {
				t.Errorf("err = %v, want %q", run.err, want)
			}
			if len(engine.Requests()) != 0 {
				t.Errorf("asked the engine anyway")
			}
		})
	}
}

func TestStudioIsAskedForATokenOnlyWhenTheEngineWantsOne(t *testing.T) {
	studio := fakeStudio(t)
	loggedIn(t, studio)
	studio.Reply("POST", "/api/auth/project-token", map[string]any{"token": "project-jwt", "expiresIn": 3600})

	// An engine with authentication off lets the request in.
	engine := capturedEngine(t)
	engine.Reply("GET", "/api/discover", map[string]any{})
	mustRunCLI(t, engine, "workspaces", "list")
	if got := engine.Only("GET", "/topics/workspaces").Header.Get("Authorization"); got != "" {
		t.Errorf("Authorization = %q", got)
	}
	if len(studio.Received("POST", "/api/auth/project-token")) != 0 {
		t.Errorf("told Studio of an engine that wanted no token")
	}

	engine = capturedEngine(t)
	engine.Fail("GET", "/api/discover", http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
	mustRunCLI(t, engine, "workspaces", "list")
	if got := engine.Only("GET", "/topics/workspaces").Header.Get("Authorization"); got != "Bearer project-jwt" {
		t.Errorf("Authorization = %q", got)
	}
	if body := studio.Only("POST", "/api/auth/project-token").JSON(t); body["team"] != nil {
		t.Errorf("asked Studio for %v", body)
	}
}

func TestStudioThatCantTellTheTeamSaysToSetOne(t *testing.T) {
	studio := fakeStudio(t)
	loggedIn(t, studio)
	studio.Fail("POST", "/api/auth/project-token", http.StatusConflict, map[string]any{"error": "team_required", "error_description": "several teams have a project at this host"})
	engine := capturedEngine(t)
	engine.Fail("GET", "/api/discover", http.StatusUnauthorized, map[string]any{"error": "unauthorized"})

	run := runCLI(t, engine, "workspaces", "list")
	if run.err == nil || !strings.HasSuffix(run.err.Error(), ": set a team (--team, COFLUX_TEAM, or team in coflux.toml), or give a token (--token)") {
		t.Errorf("err = %v", run.err)
	}
}

func TestARefusalForWantOfATokenSaysHowToGiveOne(t *testing.T) {
	engine := enginetest.New(t)
	engine.Fail("GET", "/topics/workspaces", http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
	run := runCLI(t, engine, "workspaces", "list")
	if run.err == nil || !strings.Contains(run.err.Error(), "no token was sent: set a team to authenticate through Studio") {
		t.Errorf("err = %v", run.err)
	}
}

func TestAVersionMismatchIsExplained(t *testing.T) {
	engine := enginetest.New(t)
	engine.Fail("GET", "/topics/workspaces", http.StatusConflict,
		map[string]any{"error": "version_mismatch", "details": map[string]any{"engine": "0.9", "expected": "0.12"}})
	run := runCLI(t, engine, "workspaces", "list")
	if run.err == nil || !strings.Contains(run.err.Error(), "0.9") {
		t.Errorf("err = %v", run.err)
	}
}
