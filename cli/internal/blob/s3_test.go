package blob

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// s3Server is a stand-in for S3: objects by path, and the paths asked
// for.
type s3Server struct {
	mu      sync.Mutex
	objects map[string][]byte
	paths   []string
}

func startS3(t *testing.T) (*s3Server, *S3Store) {
	t.Helper()
	s := &s3Server{objects: make(map[string][]byte)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.paths = append(s.paths, r.Method+" "+r.URL.Path)
		object, ok := s.objects[r.URL.Path]
		switch r.Method {
		case http.MethodPut:
			s.objects[r.URL.Path] = body
		case http.MethodHead:
			if !ok {
				w.WriteHeader(http.StatusNotFound)
			}
		case http.MethodGet:
			if !ok {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`))
				return
			}
			if spec := r.Header.Get("Range"); spec != "" {
				from, to, _ := strings.Cut(strings.TrimPrefix(spec, "bytes="), "-")
				start, _ := strconv.Atoi(from)
				end := len(object)
				if to != "" {
					end, _ = strconv.Atoi(to)
					end = min(end+1, len(object))
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(object[start:end])
				return
			}
			_, _ = w.Write(object)
		}
	}))
	t.Cleanup(server.Close)

	// Credentials and the endpoint come from the environment, as they
	// would for a worker, and nothing from this machine's own setup.
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	store, err := NewS3Store(context.Background(), "bucket", "/blobs/", "eu-west-1")
	if err != nil {
		t.Fatal(err)
	}
	return s, store
}

// Blobs are stored under the prefix, sharded by the key's first four
// characters, as the engine's own store lays them out.
func TestS3StoreRoundTrip(t *testing.T) {
	s, store := startS3(t)
	key, err := store.Put(strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	path := "/bucket/blobs/" + key[:2] + "/" + key[2:4] + "/" + key[4:]
	s.mu.Lock()
	stored := string(s.objects[path])
	s.mu.Unlock()
	if stored != "hello" {
		t.Fatalf("expected the blob at %s, got %q", path, stored)
	}

	reader, err := store.Get(key)
	if err != nil || reader == nil {
		t.Fatalf("get: %v", err)
	}
	data, _ := io.ReadAll(reader)
	_ = reader.Close()
	if string(data) != "hello" {
		t.Fatalf("got %q", data)
	}
	if exists, err := store.Exists(key); err != nil || !exists {
		t.Fatalf("exists: %v, %v", exists, err)
	}
	reader, err = store.GetRange(key, 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	data, _ = io.ReadAll(reader)
	_ = reader.Close()
	if string(data) != "ell" {
		t.Fatalf("range: %q", data)
	}
	target := filepath.Join(t.TempDir(), "d", "blob")
	if ok, err := store.Download(key, target); err != nil || !ok {
		t.Fatalf("download: %v, %v", ok, err)
	}
}

// One that isn't there is missing, not a failure, so another store can be
// tried.
func TestS3StoreMissingBlob(t *testing.T) {
	_, store := startS3(t)
	if reader, err := store.Get("abcdef"); err != nil || reader != nil {
		t.Fatalf("get: %v, %v", reader, err)
	}
	if reader, err := store.GetRange("abcdef", 0, 2); err != nil || reader != nil {
		t.Fatalf("get range: %v, %v", reader, err)
	}
	if exists, err := store.Exists("abcdef"); err != nil || exists {
		t.Fatalf("exists: %v, %v", exists, err)
	}
	if ok, err := store.Download("abcdef", filepath.Join(t.TempDir(), "x")); err != nil || ok {
		t.Fatalf("download: %v, %v", ok, err)
	}
}

func TestS3KeyWithoutPrefix(t *testing.T) {
	store := &S3Store{}
	if got := store.s3Key("abcdef"); got != "ab/cd/ef" {
		t.Errorf("got %q", got)
	}
	if got := store.s3Key("abc"); got != "abc" {
		t.Errorf("short key: %q", got)
	}
}
