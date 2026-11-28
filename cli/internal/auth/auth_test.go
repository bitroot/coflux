package auth

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
)

// studio stands in for a Studio that gives a project token to whoever sends
// its device token, and counts how often it's asked. Any other device token
// is refused, and noted.
type studio struct {
	*httptest.Server
	asked   atomic.Int32
	foreign atomic.Int32
}

func newStudio(t *testing.T, deviceToken, projectToken string) *studio {
	t.Helper()
	s := &studio{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.asked.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+deviceToken {
			s.foreign.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"token": projectToken, "expiresIn": 3600})
	}))
	t.Cleanup(s.Close)
	return s
}

func TestCredentialsAreKeptForEachStudio(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const other = "http://localhost:7000"

	if err := SaveCredentials(DefaultStudioURL, &Credentials{DeviceToken: "one", UserEmail: "a@example.com"}); err != nil {
		t.Fatal(err)
	}
	// With or without a slash on the end, it's the same Studio.
	if err := SaveCredentials(other+"/", &Credentials{DeviceToken: "two"}); err != nil {
		t.Fatal(err)
	}
	for url, want := range map[string]string{DefaultStudioURL: "one", other: "two"} {
		if got, err := GetDeviceToken(url); err != nil || got != want {
			t.Errorf("GetDeviceToken(%q) = %q, %v, want %q", url, got, err, want)
		}
	}
	if _, err := GetDeviceToken("https://elsewhere.example.com"); err != ErrNoToken {
		t.Errorf("for a Studio that wasn't logged in to, err = %v, want ErrNoToken", err)
	}

	// Logging out of one leaves the other.
	if found, err := ClearCredentials(other); err != nil || !found {
		t.Fatalf("ClearCredentials() = %v, %v", found, err)
	}
	if found, _ := ClearCredentials(other); found {
		t.Error("ClearCredentials() found a login that had gone")
	}
	if got, _ := GetDeviceToken(DefaultStudioURL); got != "one" {
		t.Errorf("the other login = %q, want %q", got, "one")
	}

	// And out of all of them leaves no file.
	if urls, err := Logins(); err != nil || len(urls) != 1 || urls[0] != DefaultStudioURL {
		t.Errorf("Logins() = %v, %v", urls, err)
	}
	if _, err := ClearCredentials(DefaultStudioURL); err != nil {
		t.Fatal(err)
	}
	path, _ := GetCredentialsPath()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("the credentials file is still there: %v", err)
	}
}

func TestCredentialsFromBeforeTheyWereKeyedAreTheDefaultStudios(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	path, err := GetCredentialsPath()
	if err != nil {
		t.Fatal(err)
	}
	old := `{"studio_token": "old", "user_email": "a@example.com", "user_id": "u1"}`
	if err := os.WriteFile(path, []byte(old), 0600); err != nil {
		t.Fatal(err)
	}

	creds, err := LoadCredentials(DefaultStudioURL)
	if err != nil || creds == nil {
		t.Fatalf("LoadCredentials() = %v, %v", creds, err)
	}
	if creds.DeviceToken != "old" || creds.UserEmail != "a@example.com" || creds.UserID != "u1" {
		t.Errorf("LoadCredentials() = %+v", creds)
	}
	// It's not known to be any other Studio's, so no other is sent it.
	if _, err := GetDeviceToken("http://localhost:7000"); err != ErrNoToken {
		t.Errorf("for another Studio, err = %v, want ErrNoToken", err)
	}

	// Logging in elsewhere keeps it, in the file as it's now written.
	if err := SaveCredentials("http://localhost:7000", &Credentials{DeviceToken: "new"}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var written struct {
		Studios     map[string]Credentials `json:"studios"`
		StudioToken string                 `json:"studio_token"`
	}
	if err := json.Unmarshal(data, &written); err != nil {
		t.Fatal(err)
	}
	if written.StudioToken != "" || len(written.Studios) != 2 {
		t.Errorf("the file as written: %s", data)
	}
	if written.Studios[DefaultStudioURL].DeviceToken != "old" {
		t.Errorf("the old login as written: %+v", written.Studios[DefaultStudioURL])
	}
}

func TestProjectTokensComeFromTheirOwnStudio(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	first := newStudio(t, "device-1", "project-1")
	second := newStudio(t, "device-2", "project-2")
	for s, token := range map[*studio]string{first: "device-1", second: "device-2"} {
		if err := SaveCredentials(s.URL, &Credentials{DeviceToken: token}); err != nil {
			t.Fatal(err)
		}
	}

	// The same team and host, at each Studio: each is asked with its own
	// device token, and what it gives is kept apart from the other's.
	for range 2 {
		for s, want := range map[*studio]string{first: "project-1", second: "project-2"} {
			got, err := GetProjectToken("team", "host.example.com", s.URL, 60)
			if err != nil || got != want {
				t.Errorf("GetProjectToken() = %q, %v, want %q", got, err, want)
			}
		}
	}
	for _, s := range []*studio{first, second} {
		if s.asked.Load() != 1 {
			t.Errorf("a Studio was asked %d times, want once", s.asked.Load())
		}
		if s.foreign.Load() != 0 {
			t.Error("a Studio was sent a device token that wasn't its own")
		}
	}

	// Logging in again drops what the last login got, for that Studio alone.
	if err := SaveCredentials(first.URL, &Credentials{DeviceToken: "device-1"}); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*studio{first, second} {
		if _, err := GetProjectToken("team", "host.example.com", s.URL, 60); err != nil {
			t.Fatal(err)
		}
	}
	if first.asked.Load() != 2 || second.asked.Load() != 1 {
		t.Errorf("asked %d and %d times, want 2 and 1", first.asked.Load(), second.asked.Load())
	}

	// A Studio that's not been logged in to isn't asked at all.
	third := newStudio(t, "device-3", "project-3")
	if _, err := GetProjectToken("team", "host.example.com", third.URL, 60); err != ErrNoToken {
		t.Errorf("err = %v, want ErrNoToken", err)
	}
	if third.asked.Load() != 0 {
		t.Error("a Studio that wasn't logged in to was asked")
	}

	// One that refuses the token says the login's no good.
	if err := SaveCredentials(third.URL, &Credentials{DeviceToken: "stale"}); err != nil {
		t.Fatal(err)
	}
	if _, err := GetProjectToken("team", "host.example.com", third.URL, 60); err != ErrTokenInvalid {
		t.Errorf("err = %v, want ErrTokenInvalid", err)
	}
}

func TestATeamCanBeLeftForStudioToFind(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	var bodies []map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		bodies = append(bodies, body)
		if body["host"] == "known.example.com" {
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "found", "expiresIn": 3600, "team": "t1"})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"team_required"}`))
	}))
	defer server.Close()
	if err := SaveCredentials(server.URL, &Credentials{DeviceToken: "device"}); err != nil {
		t.Fatal(err)
	}

	if got, err := GetProjectToken("", "known.example.com", server.URL, 60); err != nil || got != "found" {
		t.Errorf("GetProjectToken() = %q, %v", got, err)
	}
	// No team is sent, rather than an empty one.
	if _, sent := bodies[0]["team"]; sent {
		t.Errorf("sent %v", bodies[0])
	}
	if _, err := GetProjectToken("", "unknown.example.com", server.URL, 60); err == nil {
		t.Error("expected an error where Studio finds no team")
	}
}

func TestRevoke(t *testing.T) {
	var revoked []string
	status := http.StatusNoContent
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/api/auth/device/revoke" {
			revoked = append(revoked, r.Header.Get("Authorization"))
		}
		w.WriteHeader(status)
	}))
	defer server.Close()

	if err := Revoke(server.URL+"/", "device"); err != nil {
		t.Fatal(err)
	}
	if len(revoked) != 1 || revoked[0] != "Bearer device" {
		t.Errorf("revoked = %v", revoked)
	}
	// A Studio from before it could be asked says so by not finding it.
	status = http.StatusNotFound
	if err := Revoke(server.URL, "device"); err == nil {
		t.Error("expected an error from a Studio that can't revoke")
	}
}
