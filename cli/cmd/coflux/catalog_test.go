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

func TestCatalogListShowsEachPathsHead(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog", fixture(t, "get_catalog"))

	got := lines(mustRunCLI(t, engine, "catalog", "list", "configs/"))
	want := []string{
		"Path       Version  Value                                  Published                Workspace",
		"configs/c  2        None                                   2026-11-29 20:38:34 UTC  W9Sw",
		`models/m   1        <asset "results" (2 files, 17 bytes)>  2026-11-29 20:38:32 UTC  W9Sw`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	body := engine.Only("POST", "/api/get_catalog").JSON(t)
	if want := map[string]any{"workspaceId": capturedWorkspace, "prefix": "configs/"}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}
}

func TestCatalogListSaysWhenThereIsNothing(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog", map[string]any{"entries": []any{}})

	if got := mustRunCLI(t, engine, "catalog", "list"); got != "No catalog entries.\n" {
		t.Errorf("output = %q", got)
	}
	if body := engine.Only("POST", "/api/get_catalog").JSON(t); body["prefix"] != nil {
		t.Errorf("prefix sent without one given: %v", body)
	}
}

func TestCatalogListAsJSONIsTheEntries(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog", fixture(t, "get_catalog"))

	var got []any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "catalog", "list", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if want := fixture(t, "get_catalog")["entries"]; !reflect.DeepEqual(got, want) {
		t.Errorf("output = %v, want %v", got, want)
	}
}

func TestCatalogInspectListsVersions(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog_versions", fixture(t, "get_catalog_versions"))

	got := lines(mustRunCLI(t, engine, "catalog", "inspect", "configs/c", "--limit", "5"))
	want := []string{
		"Version  Value                Published                Workspace  Published by",
		"2        None                 2026-11-29 20:38:34 UTC  W9Sw",
		`1        {"threshold" ↦ 0.7}  2026-11-29 20:38:34 UTC  W9Sw`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	body := engine.Only("POST", "/api/get_catalog_versions").JSON(t)
	want2 := map[string]any{"workspaceId": capturedWorkspace, "path": "configs/c", "limit": float64(5)}
	if !reflect.DeepEqual(body, want2) {
		t.Errorf("request = %v, want %v", body, want2)
	}
}

func TestCatalogInspectRefusesALimitBelowOne(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "catalog", "inspect", "configs/c", "--limit", "0")
	if run.err == nil || run.err.Error() != "--limit must be at least 1" {
		t.Errorf("err = %v", run.err)
	}
	if got := engine.Received("POST", "/api/get_catalog_versions"); len(got) != 0 {
		t.Errorf("asked the engine anyway")
	}
}

func TestCatalogGetResolvesAVersionByListingBelowIt(t *testing.T) {
	versions := fixture(t, "get_catalog_versions")["versions"].([]any)
	tests := []struct {
		name       string
		ref        string
		reply      []any
		wantBefore any
		wantOut    string
		wantErr    string
	}{
		{"the head", "configs/c", versions[:1], nil, "None\n", ""},
		{"a version", "configs/c@1", versions[1:], float64(2), "{\n  \"threshold\" ↦ 0.7\n}\n", ""},
		// Version 3 doesn't exist, so the newest below 4 is another.
		{"a version that isn't there", "configs/c@3", versions[:1], float64(4), "", "no such catalog version: configs/c@3"},
		{"a path with nothing", "configs/none", []any{}, nil, "", "no such catalog path: configs/none"},
		{"a version of a path with nothing", "configs/none@2", []any{}, float64(3), "", "no such catalog version: configs/none@2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := capturedEngine(t)
			engine.Reply("POST", "/api/get_catalog_versions", map[string]any{"versions": tt.reply})

			run := runCLI(t, engine, "catalog", "get", tt.ref)
			if tt.wantErr != "" {
				if run.err == nil || run.err.Error() != tt.wantErr {
					t.Errorf("err = %v, want %q", run.err, tt.wantErr)
				}
			} else if run.err != nil {
				t.Fatal(run.err)
			}
			if run.stdout != tt.wantOut {
				t.Errorf("output = %q, want %q", run.stdout, tt.wantOut)
			}
			body := engine.Only("POST", "/api/get_catalog_versions").JSON(t)
			if body["limit"] != float64(1) || body["before"] != tt.wantBefore {
				t.Errorf("request = %v, want limit 1 and before %v", body, tt.wantBefore)
			}
		})
	}
}

func TestCatalogGetRefusesAMalformedVersion(t *testing.T) {
	for _, ref := range []string{"configs/c@", "configs/c@x", "configs/c@0", "configs/c@-1"} {
		engine := capturedEngine(t)
		run := runCLI(t, engine, "catalog", "get", ref)
		if run.err == nil || !strings.Contains(run.err.Error(), "expected <path>@<number>") {
			t.Errorf("%s: err = %v", ref, run.err)
		}
		if len(engine.Received("POST", "/api/get_catalog_versions")) != 0 {
			t.Errorf("%s: asked the engine anyway", ref)
		}
	}
}

func TestCatalogGetAsJSONIsTheVersion(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog_versions", fixture(t, "get_catalog_versions_asset"))

	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "catalog", "get", "models/m", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if got["path"] != "models/m" || got["number"] != float64(1) {
		t.Errorf("output = %v", got)
	}
}

func TestCatalogPublishSendsTheValueAsGiven(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		reply   string
		wantArg []any
		wantOut string
	}{
		{"a JSON value", []string{"configs/c", `{"threshold": 0.7}`}, "publish_catalog", []any{"json", `{"threshold": 0.7}`}, "Published configs/c@1\n"},
		{"the same again", []string{"configs/c", `{"threshold": 0.7}`}, "publish_catalog_again", []any{"json", `{"threshold": 0.7}`}, "Already the head: configs/c@1\n"},
		// The literal null is a value, not the lack of one.
		{"null", []string{"configs/c", "null"}, "publish_catalog", []any{"json", "null"}, "Published configs/c@1\n"},
		{"an asset", []string{"configs/c", "--asset", "AyhfDLZgQdMx5rys7"}, "publish_catalog", []any{"asset", "AyhfDLZgQdMx5rys7"}, "Published configs/c@1\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := capturedEngine(t)
			engine.Reply("POST", "/api/publish_catalog", fixture(t, tt.reply))

			if got := mustRunCLI(t, engine, append([]string{"catalog", "publish"}, tt.args...)...); got != tt.wantOut {
				t.Errorf("output = %q, want %q", got, tt.wantOut)
			}
			body := engine.Only("POST", "/api/publish_catalog").JSON(t)
			want := map[string]any{"workspaceId": capturedWorkspace, "path": "configs/c", "argument": tt.wantArg}
			if !reflect.DeepEqual(body, want) {
				t.Errorf("request = %v, want %v", body, want)
			}
		})
	}
}

func TestCatalogPublishRefusesWhatIsntOneValue(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"neither", []string{"configs/c"}, "specify a value (JSON) or --asset <asset-id>"},
		{"both", []string{"configs/c", "1", "--asset", "A1"}, "specify either a value or --asset, not both"},
		{"not JSON", []string{"configs/c", "{bad"}, "invalid value: expected JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := capturedEngine(t)
			run := runCLI(t, engine, append([]string{"catalog", "publish"}, tt.args...)...)
			if run.err == nil || !strings.Contains(run.err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want %q", run.err, tt.wantErr)
			}
			if len(engine.Requests()) != 0 {
				t.Errorf("asked the engine anyway: %v", engine.Requests())
			}
		})
	}
}

func TestCatalogPublishReportsTheEnginesRefusal(t *testing.T) {
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/publish_catalog", http.StatusNotFound,
		map[string]any{"error": "not_found", "details": map[string]any{"argument": "asset_unknown"}})

	run := runCLI(t, engine, "catalog", "publish", "configs/c", "--asset", "nope")
	if run.err == nil || run.err.Error() != "not_found\n  argument: asset_unknown" {
		t.Errorf("err = %v", run.err)
	}
}

// catalogVersion is a version whose value is the given encoded data, with
// the given references.
func catalogVersion(path string, number int, data any, references ...any) map[string]any {
	if references == nil {
		references = []any{}
	}
	return map[string]any{
		"path": path, "number": float64(number), "workspaceId": capturedWorkspace,
		"value": map[string]any{"type": "raw", "data": data, "references": references},
	}
}

func assetRef(id string) map[string]any {
	return map[string]any{"type": "asset", "assetId": id, "asset": map[string]any{"name": id, "totalCount": 1, "totalSize": 1}}
}

func ref(index int) map[string]any {
	return map[string]any{"type": "ref", "index": float64(index)}
}

// serveAsset has the engine hold an asset whose entries are the given
// files, by path, each with its content as a blob.
func serveAsset(engine *enginetest.Engine, id string, files map[string]string) {
	entries := map[string]any{}
	for path, content := range files {
		key := id + "-" + strings.ReplaceAll(path, "/", "-")
		entries[path] = map[string]any{"blobKey": key, "size": float64(len(content)), "metadata": map[string]any{}}
		engine.Blob(key, []byte(content))
	}
	engine.Topic("asset/"+id, map[string]any{"name": id, "entries": entries})
}

func readTree(t *testing.T, root string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		files[filepath.ToSlash(rel)] = string(content)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestCatalogDownloadLaysOutAssetsByWhereTheyAreInTheValue(t *testing.T) {
	tests := []struct {
		name    string
		version map[string]any
		want    map[string]string
	}{
		{
			// A lone asset, however deep, restores flat.
			"a lone nested asset",
			catalogVersion("models/m", 1, map[string]any{"type": "dict", "items": []any{"model", ref(0)}}, assetRef("A1")),
			map[string]string{"weights.bin": "w", "sub/config.json": "{}"},
		},
		{
			"several assets",
			catalogVersion("models/m", 1,
				map[string]any{"type": "dict", "items": []any{
					"train", ref(0),
					"test", []any{ref(1)},
				}},
				assetRef("A1"), assetRef("A2")),
			map[string]string{
				"train/weights.bin": "w", "train/sub/config.json": "{}",
				"test/0/data.csv": "a,b",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := capturedEngine(t)
			engine.Reply("POST", "/api/get_catalog_versions", map[string]any{"versions": []any{tt.version}})
			serveAsset(engine, "A1", map[string]string{"weights.bin": "w", "sub/config.json": "{}"})
			serveAsset(engine, "A2", map[string]string{"data.csv": "a,b"})
			dest := t.TempDir()

			out := mustRunCLI(t, engine, "catalog", "download", "models/m", "--to", dest)
			if got := readTree(t, dest); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("files = %v, want %v", got, tt.want)
			}
			if !strings.HasPrefix(out, "Downloading models/m@1 (") || !strings.HasSuffix(out, "Download complete.\n") {
				t.Errorf("output = %q", out)
			}
		})
	}
}

func TestCatalogDownloadRefusesKeysThatNameOneDirectory(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog_versions", map[string]any{"versions": []any{
		catalogVersion("models/m", 1,
			map[string]any{"type": "dict", "items": []any{"a/b", ref(0), "a_b", ref(1)}},
			assetRef("A1"), assetRef("A2")),
	}})
	serveAsset(engine, "A1", map[string]string{"x": "1"})
	serveAsset(engine, "A2", map[string]string{"y": "2"})
	dest := t.TempDir()

	run := runCLI(t, engine, "catalog", "download", "models/m", "--to", dest)
	want := `assets at "a/b" and "a_b" would both restore into ` + filepath.Join(dest, "a_b")
	if run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v, want %q", run.err, want)
	}
	if got := readTree(t, dest); len(got) != 0 {
		t.Errorf("wrote %v before refusing", got)
	}
}

func TestCatalogDownloadOfAValueWithoutAssetsIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog_versions", fixture(t, "get_catalog_versions"))

	run := runCLI(t, engine, "catalog", "download", "configs/c")
	want := "nothing to download: configs/c@2 holds no assets (see 'coflux catalog get configs/c')"
	if run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v, want %q", run.err, want)
	}
}

func TestCatalogDownloadKeepsExistingFilesUnlessForced(t *testing.T) {
	setup := func(t *testing.T) (*enginetest.Engine, string) {
		engine := capturedEngine(t)
		engine.Reply("POST", "/api/get_catalog_versions", fixture(t, "get_catalog_versions_asset"))
		serveAsset(engine, "AyhfDLZgQdMx5rys7", map[string]string{"data.txt": "new", "sub/b.csv": "a,b"})
		dest := t.TempDir()
		if err := os.WriteFile(filepath.Join(dest, "data.txt"), []byte("old"), 0644); err != nil {
			t.Fatal(err)
		}
		return engine, dest
	}

	engine, dest := setup(t)
	run := runCLI(t, engine, "catalog", "download", "models/m", "--to", dest)
	if run.err == nil || !strings.Contains(run.err.Error(), "use --force to overwrite") {
		t.Errorf("err = %v", run.err)
	}
	if got := readTree(t, dest); !reflect.DeepEqual(got, map[string]string{"data.txt": "old"}) {
		t.Errorf("files = %v", got)
	}

	engine, dest = setup(t)
	mustRunCLI(t, engine, "catalog", "download", "models/m", "--to", dest, "--force", "--match", "*.txt")
	if got := readTree(t, dest); !reflect.DeepEqual(got, map[string]string{"data.txt": "new"}) {
		t.Errorf("files = %v", got)
	}
}

func TestCatalogDownloadOfAMissingAssetWritesNothing(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog_versions", map[string]any{"versions": []any{
		catalogVersion("models/m", 1, []any{ref(0), ref(1)}, assetRef("A1"), assetRef("gone")),
	}})
	serveAsset(engine, "A1", map[string]string{"x": "1"})
	dest := t.TempDir()

	run := runCLI(t, engine, "catalog", "download", "models/m", "--to", dest)
	if run.err == nil || run.err.Error() != "asset 'gone' not found" {
		t.Errorf("err = %v", run.err)
	}
	if got := readTree(t, dest); len(got) != 0 {
		t.Errorf("wrote %v", got)
	}
}

// A value too big to send inline is fetched from the blob store before
// its assets are looked for.
func TestCatalogDownloadFetchesABlobBackedValue(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/get_catalog_versions", map[string]any{"versions": []any{
		map[string]any{
			"path": "datasets/split", "number": 1.0, "workspaceId": capturedWorkspace,
			"value": map[string]any{
				"type": "blob", "key": "k1", "size": 4096.0,
				"references": []any{assetRef("A1"), assetRef("A2")},
			},
		},
	}})
	engine.Blob("k1", []byte(`{"type": "dict", "items": ["train", {"type": "ref", "index": 0}, "test", {"type": "ref", "index": 1}, "ratio", 0.8]}`))
	serveAsset(engine, "A1", map[string]string{"train.txt": "training rows"})
	serveAsset(engine, "A2", map[string]string{"test.txt": "test rows"})
	dest := t.TempDir()

	mustRunCLI(t, engine, "catalog", "download", "datasets/split", "--to", dest)
	want := map[string]string{"train/train.txt": "training rows", "test/test.txt": "test rows"}
	if got := readTree(t, dest); !reflect.DeepEqual(got, want) {
		t.Errorf("files = %v, want %v", got, want)
	}
}
