package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

const capturedAsset = "AyhfDLZgQdMx5rys7"

// assetEngine is a fake engine with the captured asset (data.txt and
// sub/b.csv), and the blobs behind it.
func assetEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	asset := fixture(t, "asset")
	engine.Topic("asset/"+capturedAsset, asset)
	contents := map[string]string{"data.txt": "asset content", "sub/b.csv": "a,b\n"}
	for path, entry := range asset["entries"].(map[string]any) {
		engine.Blob(entry.(map[string]any)["blobKey"].(string), []byte(contents[path]))
	}
	return engine
}

func TestAssetsInspectListsTheEntries(t *testing.T) {
	engine := assetEngine(t)
	got := lines(mustRunCLI(t, engine, "assets", "inspect", capturedAsset))
	want := []string{
		"Name: results",
		"Path       Size      Type                       Blob key",
		"data.txt   13 bytes  text/plain; charset=utf-8  f0ca4f3428400218839ff3b2f0872da6cbd7418fa170902b8049e3f5391dbdab",
		"sub/b.csv  4 bytes   text/csv; charset=utf-8    5be08c9684a1d25efcee09318204824278b08bbfb4aef973ffefd0b9d7478313",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	got = lines(mustRunCLI(t, engine, "assets", "inspect", capturedAsset, "--match", "*.txt"))
	if len(got) != 4 || got[1] != "Matched 1 of 2 entries." || !strings.HasPrefix(got[3], "data.txt") {
		t.Errorf("output = %q", got)
	}
	got = lines(mustRunCLI(t, engine, "assets", "inspect", capturedAsset, "--match", "*.png"))
	if want := []string{"Name: results", "Matched 0 of 2 entries.", "No entries to display."}; !slices.Equal(got, want) {
		t.Errorf("output = %q", got)
	}
}

func TestAssetsInspectAsJSONIsTheTopic(t *testing.T) {
	engine := assetEngine(t)
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "assets", "inspect", capturedAsset, "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, fixture(t, "asset")) {
		t.Errorf("output = %v", got)
	}
}

func TestAssetsOfAnAssetThatIsntThereAreAnError(t *testing.T) {
	engine := capturedEngine(t)
	for _, command := range []string{"inspect", "download"} {
		run := runCLI(t, engine, "assets", command, "Anope")
		if run.err == nil || run.err.Error() != "asset 'Anope' not found" {
			t.Errorf("%s: err = %v", command, run.err)
		}
	}
}

func TestAssetsDownloadWritesTheFilesByTheirPaths(t *testing.T) {
	engine := assetEngine(t)
	dest := t.TempDir()
	out := mustRunCLI(t, engine, "assets", "download", capturedAsset, "--to", dest)
	if want := map[string]string{"data.txt": "asset content", "sub/b.csv": "a,b\n"}; !reflect.DeepEqual(readTree(t, dest), want) {
		t.Errorf("files = %v, want %v", readTree(t, dest), want)
	}
	got := lines(out)
	if got[0] != "Downloading 2 files (17 bytes)..." || got[len(got)-1] != "Download complete." {
		t.Errorf("output = %q", got)
	}
	if fetched := engine.Received("GET", "/blobs/f0ca4f3428400218839ff3b2f0872da6cbd7418fa170902b8049e3f5391dbdab"); len(fetched) != 1 {
		t.Errorf("fetched data.txt %d times", len(fetched))
	}
}

func TestAssetsDownloadOfSomeFiles(t *testing.T) {
	engine := assetEngine(t)
	dest := t.TempDir()
	out := mustRunCLI(t, engine, "assets", "download", capturedAsset, "--to", dest, "--match", "sub/*")
	if want := map[string]string{"sub/b.csv": "a,b\n"}; !reflect.DeepEqual(readTree(t, dest), want) {
		t.Errorf("files = %v", readTree(t, dest))
	}
	if !strings.HasPrefix(out, "Matched 1 of 2 entries.\n") {
		t.Errorf("output = %q", out)
	}

	if got := mustRunCLI(t, engine, "assets", "download", capturedAsset, "--to", dest, "--match", "*.png"); got != "Matched 0 of 2 entries.\nNothing to download\n" {
		t.Errorf("output = %q", got)
	}
}

func TestAssetsDownloadKeepsExistingFilesUnlessForced(t *testing.T) {
	engine := assetEngine(t)
	dest := t.TempDir()
	if err := os.WriteFile(filepath.Join(dest, "data.txt"), []byte("mine"), 0644); err != nil {
		t.Fatal(err)
	}
	run := runCLI(t, engine, "assets", "download", capturedAsset, "--to", dest)
	if run.err == nil || run.err.Error() != "file already exists at path: "+filepath.Join(dest, "data.txt")+" (use --force to overwrite)" {
		t.Errorf("err = %v", run.err)
	}
	if got := readTree(t, dest); !reflect.DeepEqual(got, map[string]string{"data.txt": "mine"}) {
		t.Errorf("files = %v", got)
	}

	mustRunCLI(t, engine, "assets", "download", capturedAsset, "--to", dest, "--force")
	if got := readTree(t, dest)["data.txt"]; got != "asset content" {
		t.Errorf("data.txt = %q", got)
	}

	if err := os.Remove(filepath.Join(dest, "sub", "b.csv")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dest, "sub", "b.csv"), 0755); err != nil {
		t.Fatal(err)
	}
	if run := runCLI(t, engine, "assets", "download", capturedAsset, "--to", dest, "--force"); run.err == nil || !strings.HasPrefix(run.err.Error(), "cannot overwrite non-file") {
		t.Errorf("err = %v", run.err)
	}
}

func TestAssetsDownloadOfABlobThatIsntThereIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("asset/A1", map[string]any{"entries": map[string]any{"x": map[string]any{"blobKey": "gone", "size": 1.0}}})
	run := runCLI(t, engine, "assets", "download", "A1", "--to", t.TempDir())
	if run.err == nil || run.err.Error() != "failed to download x: blob not found: gone" {
		t.Errorf("err = %v", run.err)
	}
}

func TestBlobsGet(t *testing.T) {
	engine := capturedEngine(t)
	engine.Blob("k1", []byte("some bytes"))
	if got := mustRunCLI(t, engine, "blobs", "get", "k1"); got != "some bytes" {
		t.Errorf("output = %q", got)
	}

	path := filepath.Join(t.TempDir(), "out.bin")
	if got := mustRunCLI(t, engine, "blobs", "get", "k1", "-o", path); got != "" {
		t.Errorf("output = %q", got)
	}
	if content, err := os.ReadFile(path); err != nil || string(content) != "some bytes" {
		t.Errorf("file = %q, %v", content, err)
	}

	if run := runCLI(t, engine, "blobs", "get", "k2"); run.err == nil || run.err.Error() != "blob not found: k2" {
		t.Errorf("err = %v", run.err)
	}
}

func TestMatchGlob(t *testing.T) {
	tests := []struct {
		pattern, name string
		want          bool
	}{
		{"*.txt", "a.txt", true},
		{"*.txt", "sub/a.txt", false},
		{"sub/*", "sub/a.txt", true},
		{"**/*.txt", "sub/deep/a.txt", true},
		{"sub/**", "sub/deep/a.txt", true},
		{"sub/**/*.csv", "sub/deep/a.txt", false},
		{"other/**", "sub/a.txt", false},
	}
	for _, tt := range tests {
		if got := matchGlob(tt.pattern, tt.name); got != tt.want {
			t.Errorf("matchGlob(%q, %q) = %v, want %v", tt.pattern, tt.name, got, tt.want)
		}
	}
}
