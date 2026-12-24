package adapter

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/version"
)

// More than a pipe holds, written before anything else.
func TestStderrDoesNotBlockTheExecutor(t *testing.T) {
	original := os.Stderr
	discard, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = discard.Close() }()
	os.Stderr = discard
	defer func() { os.Stderr = original }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ready := `{"method":"ready","params":{"version":"` + version.APIVersion() + `"}}`
	script := `head -c 1000000 /dev/zero >&2; echo '` + ready + `'; cat >/dev/null`
	executor, err := NewCommandAdapter([]string{"sh", "-c", script}).SpawnExecutor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = executor.Close() }()
	if err := executor.WaitReady(ctx); err != nil {
		t.Fatalf("never became ready: %v", err)
	}
}
