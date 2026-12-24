package blob

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeStore records what it was asked, so a test can tell an upload that
// happened from one that was skipped.
type fakeStore struct {
	content     map[string][]byte
	existsErr   error
	existsCalls int
}

func (f *fakeStore) Get(key string) (io.ReadCloser, error) {
	content, ok := f.content[key]
	if !ok {
		return nil, nil
	}
	return io.NopCloser(bytes.NewReader(content)), nil
}

func (f *fakeStore) GetRange(key string, offset, length int64) (io.ReadCloser, error) {
	content, ok := f.content[key]
	if !ok {
		return nil, nil
	}
	if offset > int64(len(content)) {
		return nil, fmt.Errorf("range not satisfiable")
	}
	end := int64(len(content))
	if length >= 0 && offset+length < end {
		end = offset + length
	}
	return io.NopCloser(bytes.NewReader(content[offset:end])), nil
}

func (f *fakeStore) Exists(key string) (bool, error) {
	f.existsCalls++
	if f.existsErr != nil {
		return false, f.existsErr
	}
	_, ok := f.content[key]
	return ok, nil
}

func (f *fakeStore) Put(reader io.Reader) (string, error)    { return "", nil }
func (f *fakeStore) Upload(path string) (string, error)      { return "", nil }
func (f *fakeStore) Download(key, path string) (bool, error) { return false, nil }

func stored(key string, content string) *fakeStore {
	return &fakeStore{content: map[string][]byte{key: []byte(content)}}
}

func TestSkipUploadBelowThreshold(t *testing.T) {
	store := stored("abc", "hello")
	if skipUpload(store, "abc", existsCheckThreshold-1) {
		t.Fatal("expected small content to be uploaded without checking")
	}
	if store.existsCalls != 0 {
		t.Fatalf("expected no existence check, got %d", store.existsCalls)
	}
}

func TestSkipUploadWhenPresent(t *testing.T) {
	if !skipUpload(stored("abc", "hello"), "abc", existsCheckThreshold) {
		t.Fatal("expected stored content to be skipped")
	}
}

func TestSkipUploadWhenAbsent(t *testing.T) {
	if skipUpload(stored("abc", "hello"), "other", existsCheckThreshold) {
		t.Fatal("expected absent content to be uploaded")
	}
}

func TestSkipUploadOnCheckFailure(t *testing.T) {
	// The check is an optimisation, so a store that can't answer must not
	// stop the upload.
	store := stored("abc", "hello")
	store.existsErr = errors.New("nope")
	if skipUpload(store, "abc", existsCheckThreshold) {
		t.Fatal("expected a failed check to fall back to uploading")
	}
}

func TestRangeHeader(t *testing.T) {
	for _, c := range []struct {
		offset, length int64
		want           string
	}{
		{0, 16, "bytes=0-15"},
		{1000, 16, "bytes=1000-1015"},
		{1000, -1, "bytes=1000-"},
	} {
		if got := rangeHeader(c.offset, c.length); got != c.want {
			t.Errorf("rangeHeader(%d, %d) = %q, want %q", c.offset, c.length, got, c.want)
		}
	}
}

func TestManagerGetRangeFallsThroughStores(t *testing.T) {
	// The blob is missing from the first store, so the second answers.
	m := NewManager([]Store{stored("other", "xxx"), stored("abc", "0123456789")}, t.TempDir(), 200)

	reader, err := m.GetRange("abc", 3, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "3456" {
		t.Fatalf("got %q, want %q", got, "3456")
	}
}

func TestManagerGetRangeToEnd(t *testing.T) {
	m := NewManager([]Store{stored("abc", "0123456789")}, t.TempDir(), 200)

	reader, err := m.GetRange("abc", 6, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	got, _ := io.ReadAll(reader)
	if string(got) != "6789" {
		t.Fatalf("got %q, want %q", got, "6789")
	}
}

func TestManagerGetRangeNotFound(t *testing.T) {
	m := NewManager([]Store{stored("abc", "0123456789")}, t.TempDir(), 200)
	if _, err := m.GetRange("missing", 0, 4); err == nil {
		t.Fatal("expected an error for a blob no store holds")
	}
}

// However many want it at once, a blob is downloaded once, and none is given it
// until it's whole.
func TestBlobWantedSeveralTimesAtOnceIsDownloadedOnce(t *testing.T) {
	const half = 500_000
	key := strings.Repeat("ab", 32)
	var requests atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			close(started)
		}
		_, _ = w.Write(make([]byte, half))
		w.(http.Flusher).Flush()
		<-release
		_, _ = w.Write(make([]byte, half))
	}))
	defer server.Close()
	m := NewManager([]Store{NewHTTPStore(server.URL, "")}, t.TempDir(), 100)

	sizes := make(chan int64, 4)
	fetch := func() {
		path, err := m.Download(key)
		if err != nil {
			t.Error(err)
			sizes <- -1
			return
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Error(err)
			sizes <- -1
			return
		}
		sizes <- info.Size()
	}
	go fetch()
	<-started
	for range 3 {
		go fetch()
	}
	select {
	case size := <-sizes:
		t.Errorf("given %d bytes while it was still downloading", size)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	for range 4 {
		if size := <-sizes; size != 2*half {
			t.Errorf("got %d bytes", size)
		}
	}
	if n := requests.Load(); n != 1 {
		t.Errorf("downloaded %d times", n)
	}
}

// One that fails leaves nothing that would be taken for the blob, and can be
// tried again.
func TestFailedDownloadIsntCached(t *testing.T) {
	key := strings.Repeat("ab", 32)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Content-Length", "10")
			_, _ = w.Write([]byte("part"))
			return
		}
		_, _ = w.Write([]byte("whole"))
	}))
	defer server.Close()
	m := NewManager([]Store{NewHTTPStore(server.URL, "")}, t.TempDir(), 100)
	if _, err := m.Download(key); err == nil {
		t.Fatal("expected the cut off download to fail")
	}
	entries, err := os.ReadDir(filepath.Dir(m.CachePath(key)))
	if err != nil || len(entries) != 0 {
		t.Fatalf("left behind: %v (%v)", entries, err)
	}
	path, err := m.Download(key)
	if err != nil {
		t.Fatal(err)
	}
	if content, _ := os.ReadFile(path); string(content) != "whole" {
		t.Errorf("got %q", content)
	}
}
