package blob

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// blobServer is a stand-in for the engine's blob endpoint: content by key,
// with whether each request carried the token.
type blobServer struct {
	mu          sync.Mutex
	content     map[string][]byte
	methods     []string
	auth        []string
	ignoreRange bool
}

func startBlobServer(t *testing.T) (*blobServer, *httptest.Server) {
	t.Helper()
	b := &blobServer{content: make(map[string][]byte)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/blobs/")
		body, _ := io.ReadAll(r.Body)
		b.mu.Lock()
		defer b.mu.Unlock()
		b.methods = append(b.methods, r.Method)
		b.auth = append(b.auth, r.Header.Get("Authorization"))
		content, ok := b.content[key]
		switch r.Method {
		case http.MethodPut:
			b.content[key] = body
			w.WriteHeader(http.StatusCreated)
		case http.MethodHead:
			if !ok {
				w.WriteHeader(http.StatusNotFound)
			}
		case http.MethodGet:
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if spec := r.Header.Get("Range"); spec != "" && !b.ignoreRange {
				from, to, _ := strings.Cut(strings.TrimPrefix(spec, "bytes="), "-")
				start, _ := strconv.Atoi(from)
				end := len(content)
				if to != "" {
					end, _ = strconv.Atoi(to)
					end++
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(content[start:min(end, len(content))])
				return
			}
			_, _ = w.Write(content)
		}
	}))
	t.Cleanup(server.Close)
	return b, server
}

func (b *blobServer) requests() ([]string, []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.methods...), append([]string(nil), b.auth...)
}

// A blob is stored under the hash of its content, and read back by it.
func TestHTTPStoreRoundTrip(t *testing.T) {
	b, server := startBlobServer(t)
	store := NewHTTPStore(server.URL+"/blobs", "token")

	key, err := store.Put(strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	want, _ := ComputeKey(strings.NewReader("hello"))
	if key != want {
		t.Fatalf("key = %s, want %s", key, want)
	}
	reader, err := store.Get(key)
	if err != nil || reader == nil {
		t.Fatalf("get: %v", err)
	}
	got, _ := io.ReadAll(reader)
	_ = reader.Close()
	if string(got) != "hello" {
		t.Fatalf("got %q", got)
	}
	if exists, err := store.Exists(key); err != nil || !exists {
		t.Fatalf("exists: %v, %v", exists, err)
	}

	_, auth := b.requests()
	for _, a := range auth {
		if a != "Bearer token" {
			t.Errorf("a request was sent %q", a)
		}
	}
}

// One that isn't there is reported as missing, not as a failure, so that
// another store can be tried.
func TestHTTPStoreMissingBlob(t *testing.T) {
	_, server := startBlobServer(t)
	store := NewHTTPStore(server.URL+"/blobs", "")

	if reader, err := store.Get("missing"); err != nil || reader != nil {
		t.Fatalf("get: %v, %v", reader, err)
	}
	if reader, err := store.GetRange("missing", 0, 4); err != nil || reader != nil {
		t.Fatalf("get range: %v, %v", reader, err)
	}
	if exists, err := store.Exists("missing"); err != nil || exists {
		t.Fatalf("exists: %v, %v", exists, err)
	}
	if ok, err := store.Download("missing", filepath.Join(t.TempDir(), "x")); err != nil || ok {
		t.Fatalf("download: %v, %v", ok, err)
	}
}

func TestHTTPStoreFailureIsAnError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)
	store := NewHTTPStore(server.URL, "")
	if _, err := store.Get("k"); err == nil {
		t.Error("get: expected an error")
	}
	if _, err := store.GetRange("k", 0, 1); err == nil {
		t.Error("get range: expected an error")
	}
	if _, err := store.Exists("k"); err == nil {
		t.Error("exists: expected an error")
	}
	if _, err := store.Put(strings.NewReader("x")); err == nil {
		t.Error("put: expected an error")
	}
}

func TestHTTPStoreRanges(t *testing.T) {
	b, server := startBlobServer(t)
	store := NewHTTPStore(server.URL+"/blobs", "")
	key, _ := store.Put(strings.NewReader("0123456789"))

	read := func(offset, length int64) string {
		t.Helper()
		reader, err := store.GetRange(key, offset, length)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reader.Close() }()
		data, _ := io.ReadAll(reader)
		return string(data)
	}
	if got := read(2, 3); got != "234" {
		t.Errorf("middle: %q", got)
	}
	if got := read(7, -1); got != "789" {
		t.Errorf("to the end: %q", got)
	}
	// Nothing is asked for an empty range.
	before, _ := b.requests()
	if got := read(4, 0); got != "" {
		t.Errorf("empty: %q", got)
	}
	if after, _ := b.requests(); len(after) != len(before) {
		t.Error("an empty range was asked for")
	}

	// A store that ignores the range would give the wrong bytes.
	b.mu.Lock()
	b.ignoreRange = true
	b.mu.Unlock()
	if _, err := store.GetRange(key, 2, 3); err == nil {
		t.Error("expected a whole blob in answer to a range to be refused")
	}
}

func TestHTTPStoreUploadAndDownloadFiles(t *testing.T) {
	_, server := startBlobServer(t)
	store := NewHTTPStore(server.URL+"/blobs", "")
	dir := t.TempDir()
	source := filepath.Join(dir, "source")
	_ = os.WriteFile(source, []byte("file content"), 0o644)

	key, err := store.Upload(source)
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "a", "b", "target")
	if ok, err := store.Download(key, target); err != nil || !ok {
		t.Fatalf("download: %v, %v", ok, err)
	}
	if data, _ := os.ReadFile(target); string(data) != "file content" {
		t.Fatalf("got %q", data)
	}
	if _, err := store.Upload(filepath.Join(dir, "missing")); err == nil {
		t.Error("expected uploading a missing file to fail")
	}
}

// Content big enough to be worth asking about isn't sent again when the
// store already has it.
func TestHTTPStoreSkipsUploadingWhatItHas(t *testing.T) {
	b, server := startBlobServer(t)
	store := NewHTTPStore(server.URL+"/blobs", "")
	big := bytes.Repeat([]byte("x"), existsCheckThreshold)

	if _, err := store.Put(bytes.NewReader(big)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(bytes.NewReader(big)); err != nil {
		t.Fatal(err)
	}
	methods, _ := b.requests()
	if strings.Join(methods, " ") != "HEAD PUT HEAD" {
		t.Fatalf("requests: %v", methods)
	}
}

// The manager downloads into its cache once, and serves from it after.
func TestManagerCachesDownloads(t *testing.T) {
	b, server := startBlobServer(t)
	store := NewHTTPStore(server.URL+"/blobs", "")
	key, _ := store.Put(strings.NewReader("cached"))
	m := NewManager([]Store{store}, t.TempDir(), 100)

	first, err := m.Download(key)
	if err != nil {
		t.Fatal(err)
	}
	second, err := m.Download(key)
	if err != nil || first != second {
		t.Fatalf("second download: %q, %v", second, err)
	}
	if data, _ := os.ReadFile(first); string(data) != "cached" {
		t.Fatalf("got %q", data)
	}
	methods, _ := b.requests()
	if gets := strings.Count(strings.Join(methods, " "), "GET"); gets != 1 {
		t.Fatalf("expected one fetch, got %d", gets)
	}
	if _, err := m.Download("0000missing"); err == nil {
		t.Error("expected a missing blob to be an error")
	}
}

func TestManagerUploadsToItsFirstStore(t *testing.T) {
	_, first := startBlobServer(t)
	second, secondServer := startBlobServer(t)
	m := NewManager([]Store{NewHTTPStore(first.URL+"/blobs", ""), NewHTTPStore(secondServer.URL+"/blobs", "")}, t.TempDir(), 100)
	if _, err := m.UploadData([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if methods, _ := second.requests(); len(methods) != 0 {
		t.Errorf("the second store was used: %v", methods)
	}

	empty := NewManager(nil, t.TempDir(), 100)
	if _, err := empty.UploadData([]byte("data")); err == nil {
		t.Error("expected an error with no stores")
	}
	if _, err := empty.Upload("/x"); err == nil {
		t.Error("expected an error with no stores")
	}
	if _, err := empty.Put(strings.NewReader("x")); err == nil {
		t.Error("expected an error with no stores")
	}
}

func TestManagerDownloadsRangesToFiles(t *testing.T) {
	_, server := startBlobServer(t)
	store := NewHTTPStore(server.URL+"/blobs", "")
	key, _ := store.Put(strings.NewReader("0123456789"))
	m := NewManager([]Store{store}, t.TempDir(), 100)
	dir := t.TempDir()

	target := filepath.Join(dir, "x", "range")
	if err := m.DownloadRangeTo(key, target, 3, 2); err != nil {
		t.Fatal(err)
	}
	if data, _ := os.ReadFile(target); string(data) != "34" {
		t.Fatalf("got %q", data)
	}
	empty := filepath.Join(dir, "empty")
	if err := m.DownloadRangeTo(key, empty, 3, 0); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(empty); err != nil || len(data) != 0 {
		t.Fatalf("empty range: %q, %v", data, err)
	}
	// A missing blob leaves no file behind.
	missing := filepath.Join(dir, "missing")
	if err := m.DownloadRangeTo("0000missing", missing, 0, 2); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Errorf("expected no file for a missing blob, got %v", err)
	}
	if err := m.DownloadRangeTo(key, missing, -1, 2); err == nil {
		t.Error("expected a negative offset to be refused")
	}
	whole := filepath.Join(dir, "whole")
	if err := m.DownloadTo(key, whole); err != nil {
		t.Fatal(err)
	}
	if err := m.DownloadTo("0000missing", whole); err == nil {
		t.Error("expected a missing blob to be an error")
	}
}
