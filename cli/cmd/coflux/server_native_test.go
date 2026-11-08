package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// A release as the server would be published: gzipped, with a checksum file.
func serveRelease(t *testing.T, content []byte, checksum func(gz []byte) string) {
	t.Helper()
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	w.Write(content)
	w.Close()
	name := fmt.Sprintf("/coflux-server-%s-%s.gz", runtime.GOOS, runtime.GOARCH)
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case name:
			rw.Write(gz.Bytes())
		case name + ".sha256":
			fmt.Fprintf(rw, "%s  %s\n", checksum(gz.Bytes()), name[1:])
		default:
			http.NotFound(rw, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("COFLUX_SERVER_DOWNLOAD_URL", server.URL)
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir())
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestServerBinaryDownloadsAndCaches(t *testing.T) {
	serveRelease(t, []byte("#!/bin/sh\n"), sha256Hex)

	path, err := serverBinary("1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != "#!/bin/sh\n" {
		t.Fatalf("got %q, %v", content, err)
	}
	if info, _ := os.Stat(path); info.Mode()&0100 == 0 {
		t.Error("not executable")
	}

	// The second time it's already there, so nothing is fetched.
	t.Setenv("COFLUX_SERVER_DOWNLOAD_URL", "http://127.0.0.1:1")
	again, err := serverBinary("1.2.3")
	if err != nil || again != path {
		t.Fatalf("got %q, %v", again, err)
	}
}

func TestServerBinaryRefusesABadChecksum(t *testing.T) {
	serveRelease(t, []byte("#!/bin/sh\n"), func([]byte) string {
		return sha256Hex([]byte("something else"))
	})

	if _, err := serverBinary("1.2.3"); err == nil {
		t.Fatal("expected a checksum mismatch")
	}
	cache, _ := os.UserCacheDir()
	entries, _ := os.ReadDir(filepath.Join(cache, "coflux", "server", "1.2.3"))
	if len(entries) != 0 {
		t.Errorf("left behind: %v", entries)
	}
}

func TestServerBinaryNeedsAReleasedVersion(t *testing.T) {
	if _, err := serverBinary("dev"); err == nil {
		t.Fatal("expected a development build to be refused")
	}
}
