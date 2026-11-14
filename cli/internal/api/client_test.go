package api

import (
	"errors"
	"testing"

	"github.com/bitroot/coflux/cli/internal/version"
)

func TestCheckVersionMismatch(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"engine", `{"error":"version_mismatch","details":{"engine":"0.13.0","server":"0.13.0","expected":"0.12"}}`, "0.13.0"},
		{"older engine", `{"error":"version_mismatch","details":{"server":"0.12.0","expected":"0.13"}}`, "0.12.0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mismatch *version.VersionMismatchError
			if !errors.As(checkVersionMismatch(409, []byte(tt.body)), &mismatch) {
				t.Fatal("expected a VersionMismatchError")
			}
			if mismatch.EngineVersion != tt.want {
				t.Errorf("EngineVersion = %q, want %q", mismatch.EngineVersion, tt.want)
			}
		})
	}
	if err := checkVersionMismatch(409, []byte(`{"error":"conflict"}`)); err != nil {
		t.Errorf("unexpected error for another conflict: %v", err)
	}
}
