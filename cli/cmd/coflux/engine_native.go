package main

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// The engine, built into a single executable, is published with each release as
// coflux-engine-<os>-<arch>.gz, with a .sha256 of that file alongside it.
const engineReleaseURL = "https://github.com/bitroot/coflux/releases/download/v%s"

// A stalled connection fails rather than hanging. The engine is tens of
// megabytes, so its whole download is allowed far longer than a response takes
// to start.
var (
	downloadTransport = func() *http.Transport {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.ResponseHeaderTimeout = 30 * time.Second
		return transport
	}()
	downloadClient = &http.Client{Transport: downloadTransport, Timeout: 15 * time.Minute}
	checksumClient = &http.Client{Transport: downloadTransport, Timeout: time.Minute}
)

// runNative runs the engine as a process of its own, rather than in Docker.
// `settings` are its COFLUX_* variables, as for the Docker image.
func runNative(binary string, port int, dataDir string, settings []string) error {
	// Settings meant for the CLI, such as COFLUX_TOKEN, mustn't reach the engine
	// from this process's environment: only those it's given here.
	env := []string{}
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "COFLUX_") && !strings.HasPrefix(entry, "PORT=") {
			env = append(env, entry)
		}
	}
	env = append(env, fmt.Sprintf("PORT=%d", port), "COFLUX_DATA_DIR="+dataDir)
	// The process launcher runs workers with this CLI.
	if self, err := os.Executable(); err == nil {
		env = append(env, "COFLUX_CLI_PATH="+self)
	}
	env = append(env, settings...)

	// In its own process group, so that Ctrl+C reaches it as a SIGTERM from here,
	// and it shuts down cleanly rather than being interrupted mid-write.
	cmd := exec.Command(binary)
	cmd.Env = env
	cmd.Dir = dataDir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to start the engine: %w", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		cmd.Process.Signal(syscall.SIGTERM)
	}()

	if err := cmd.Wait(); err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			os.Exit(exitErr.ExitCode())
		}
		return fmt.Errorf("engine exited with error: %w", err)
	}
	return nil
}

// engineBinary returns the path to the engine matching this CLI's version,
// downloading it the first time.
func engineBinary(cliVersion string) (string, error) {
	if cliVersion == "dev" || cliVersion == "" {
		return "", fmt.Errorf("this is a development build of the CLI, so there's no released " +
			"engine to match it: build one with `npm --prefix engine run build:binary` and pass " +
			"--binary engine/dist/coflux-engine, or pass --docker to use Docker")
	}
	base, path, err := engineSource(cliVersion)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(path); err == nil {
		return path, nil
	}

	name := fmt.Sprintf("coflux-engine-%s-%s.gz", runtime.GOOS, runtime.GOARCH)
	fmt.Printf("Downloading the Coflux engine (%s)...\n", cliVersion)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", fmt.Errorf("failed to create %s: %w", dir, err)
	}
	if err := download(base+"/"+name, path); err != nil {
		return "", fmt.Errorf("failed to download the engine: %w", err)
	}
	return path, nil
}

// engineSource returns where the engine for a version is downloaded from, and
// where it's kept once it has been. One fetched from elsewhere is kept apart,
// so that it's never mistaken for the release, or the release for it.
func engineSource(cliVersion string) (base string, path string, err error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", "", fmt.Errorf("failed to find a cache directory: %w", err)
	}
	dir := filepath.Join(cache, "coflux", "engine", cliVersion)
	base = os.Getenv("COFLUX_ENGINE_DOWNLOAD_URL")
	if base == "" {
		if base = os.Getenv("COFLUX_SERVER_DOWNLOAD_URL"); base != "" {
			fmt.Fprintln(os.Stderr, "warning: COFLUX_SERVER_DOWNLOAD_URL is deprecated; use COFLUX_ENGINE_DOWNLOAD_URL")
		}
	}
	if base == "" {
		base = fmt.Sprintf(engineReleaseURL, cliVersion)
	} else {
		source := sha256.Sum256([]byte(base))
		dir = filepath.Join(cache, "coflux", "engine", "custom", hex.EncodeToString(source[:8]), cliVersion)
	}
	return base, filepath.Join(dir, "coflux-engine"), nil
}

// download fetches a gzipped executable and its checksum, and only puts it in
// place if the checksum matches.
func download(url string, path string) error {
	expected, err := fetchChecksum(url + ".sha256")
	if err != nil {
		return err
	}

	response, err := downloadClient.Get(url)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", url, response.Status)
	}

	hash := sha256.New()
	gz, err := gzip.NewReader(io.TeeReader(response.Body, hash))
	if err != nil {
		return err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), "coflux-engine-*")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	if _, err := io.Copy(temporary, gz); err != nil {
		temporary.Close()
		return err
	}
	// Read to the end, so the hash covers the whole file.
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if actual := hex.EncodeToString(hash.Sum(nil)); actual != expected {
		return fmt.Errorf("checksum mismatch: expected %s, got %s", expected, actual)
	}
	if err := os.Chmod(temporary.Name(), 0755); err != nil {
		return err
	}
	return os.Rename(temporary.Name(), path)
}

func fetchChecksum(url string) (string, error) {
	response, err := checksumClient.Get(url)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s: %s", url, response.Status)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1024))
	if err != nil {
		return "", err
	}
	// The format `sha256sum` writes: the digest, then the file name.
	fields := strings.Fields(string(body))
	if len(fields) == 0 || len(fields[0]) != 64 {
		return "", fmt.Errorf("%s: not a checksum", url)
	}
	return strings.ToLower(fields[0]), nil
}
