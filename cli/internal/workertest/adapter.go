// Package workertest has stand-ins for the two peers a worker talks to: an
// adapter process, scripted from the test, and the engine's side of the
// worker protocol.
package workertest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/adapter"
)

// Wait is how long a test waits for something it expects to happen.
const Wait = 5 * time.Second

// adapterArg marks an invocation of the test binary as a stand-in adapter.
const adapterArg = "workertest-adapter"

// RunAdapterIfRequested turns the test binary into a stand-in adapter
// process when it was started as one, and doesn't return in that case.
// Call it first thing in TestMain.
//
// The process relays its stdin and stdout over a Unix socket to the test
// that started it, so the adapter's side of the protocol is scripted from
// the test while the CLI still starts, talks to, kills and reaps a real
// process.
func RunAdapterIfRequested() {
	if len(os.Args) < 4 || os.Args[1] != adapterArg {
		return
	}
	socket, mode, rest := os.Args[2], os.Args[3], os.Args[4:]
	conn, err := net.Dial("unix", socket)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		exit(2)
	}
	hello, _ := json.Marshal(map[string]any{"mode": mode, "modules": rest, "pid": os.Getpid()})
	if _, err := conn.Write(append(hello, '\n')); err != nil {
		exit(2)
	}

	if mode == "discover" {
		var answer struct {
			Stdout string `json:"stdout"`
			Stderr string `json:"stderr"`
			Exit   int    `json:"exit"`
		}
		if err := json.NewDecoder(conn).Decode(&answer); err != nil {
			exit(2)
		}
		_, _ = os.Stdout.WriteString(answer.Stdout)
		_, _ = os.Stderr.WriteString(answer.Stderr)
		exit(answer.Exit)
	}

	// Either end closing is the process exiting, as an adapter does once
	// the CLI closes its stdin.
	go func() {
		_, _ = io.Copy(conn, os.Stdin)
		exit(0)
	}()
	_, _ = io.Copy(os.Stdout, conn)
	exit(0)
}

// exit ends the process at once. Unlike os.Exit, it doesn't wait for the
// race detector's report, which takes a second.
func exit(code int) {
	syscall.Exit(code)
}

// Adapter is the test's end of stand-in adapter processes.
type Adapter struct {
	t        testing.TB
	listener net.Listener

	// Manifest is what discovery reports. DiscoverStderr and DiscoverExit
	// make it fail, wholly or in part.
	Manifest       adapter.DiscoveryManifest
	DiscoverStderr string
	DiscoverExit   int

	mu           sync.Mutex
	readyVersion *string
	spawned      []*Executor
	discovered   [][]string
	changed      chan struct{}
	executes     chan *Executor
}

// NewAdapter listens for stand-in adapter processes. They announce
// protocol version "dev" unless told otherwise.
func NewAdapter(t testing.TB) *Adapter {
	t.Helper()
	// A short path: a socket's is limited to about a hundred bytes.
	dir, err := os.MkdirTemp("", "wt")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", filepath.Join(dir, "a"))
	if err != nil {
		t.Fatal(err)
	}
	dev := "dev"
	a := &Adapter{
		t:            t,
		listener:     listener,
		readyVersion: &dev,
		changed:      make(chan struct{}),
		executes:     make(chan *Executor, 100),
	}
	t.Cleanup(func() {
		_ = listener.Close()
		_ = os.RemoveAll(dir)
		a.mu.Lock()
		spawned := a.spawned
		a.mu.Unlock()
		for _, e := range spawned {
			_ = e.conn.Close()
		}
	})
	go a.accept()
	return a
}

// Command is the command a worker runs as its adapter.
func (a *Adapter) Command() []string {
	return []string{os.Args[0], adapterArg, a.listener.Addr().String()}
}

// CommandAdapter is the adapter a worker or pool is given.
func (a *Adapter) CommandAdapter() *adapter.CommandAdapter {
	return adapter.NewCommandAdapter(a.Command())
}

// AnnounceVersion sets the version later processes announce as ready. A
// nil version leaves the ready message to the test.
func (a *Adapter) AnnounceVersion(version *string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.readyVersion = version
}

func (a *Adapter) accept() {
	for {
		conn, err := a.listener.Accept()
		if err != nil {
			return
		}
		go a.serve(conn)
	}
}

func (a *Adapter) serve(conn net.Conn) {
	reader := bufio.NewReader(conn)
	line, err := reader.ReadBytes('\n')
	if err != nil {
		_ = conn.Close()
		return
	}
	var hello struct {
		Mode    string   `json:"mode"`
		Modules []string `json:"modules"`
		PID     int      `json:"pid"`
	}
	if json.Unmarshal(line, &hello) != nil {
		_ = conn.Close()
		return
	}

	if hello.Mode == "discover" {
		a.mu.Lock()
		a.discovered = append(a.discovered, hello.Modules)
		manifest, _ := json.Marshal(a.Manifest)
		answer, _ := json.Marshal(map[string]any{
			"stdout": string(manifest),
			"stderr": a.DiscoverStderr,
			"exit":   a.DiscoverExit,
		})
		a.mu.Unlock()
		_, _ = conn.Write(answer)
		_ = conn.Close()
		return
	}

	e := &Executor{
		t:        a.t,
		PID:      hello.PID,
		conn:     conn,
		received: make(chan Message, 1000),
		gone:     make(chan struct{}),
	}
	a.mu.Lock()
	a.spawned = append(a.spawned, e)
	version := a.readyVersion
	close(a.changed)
	a.changed = make(chan struct{})
	a.mu.Unlock()

	if version != nil {
		e.Send("ready", map[string]any{"version": *version})
	}

	first := true
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			close(e.received)
			close(e.gone)
			return
		}
		var msg Message
		if err := json.Unmarshal(line, &msg); err != nil {
			a.t.Errorf("the CLI sent the adapter a line that isn't JSON: %q", line)
			continue
		}
		msg.Raw = line
		if first && msg.Method == "execute" {
			first = false
			e.Execute = msg
			a.executes <- e
			continue
		}
		e.received <- msg
	}
}

// NextExecute waits for a process to be sent an execution, and returns it.
func (a *Adapter) NextExecute(t testing.TB) *Executor {
	t.Helper()
	select {
	case e := <-a.executes:
		return e
	case <-time.After(Wait):
		t.Fatal("no process was sent an execution")
		return nil
	}
}

// Spawned is every process started so far, idle ones included.
func (a *Adapter) Spawned() []*Executor {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]*Executor(nil), a.spawned...)
}

// WaitSpawned waits until n processes have been started in all.
func (a *Adapter) WaitSpawned(t testing.TB, n int) {
	t.Helper()
	deadline := time.After(Wait)
	for {
		a.mu.Lock()
		count := len(a.spawned)
		changed := a.changed
		a.mu.Unlock()
		if count >= n {
			return
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("expected %d processes to have been started, got %d", n, count)
		}
	}
}

// Discovered is the modules each discovery was asked for.
func (a *Adapter) Discovered() [][]string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([][]string(nil), a.discovered...)
}

// Message is a line the CLI sent an adapter: a notification or a response.
type Message struct {
	Method string          `json:"method"`
	ID     *int            `json:"id"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	Raw []byte `json:"-"`
}

// Decode unmarshals the message's params, or its result for a response.
func (m Message) Decode(t testing.TB, into any) {
	t.Helper()
	data := m.Params
	if m.ID != nil {
		data = m.Result
	}
	if err := json.Unmarshal(data, into); err != nil {
		t.Fatalf("decoding %s: %v", m.Raw, err)
	}
}

// Executor is the test's end of one stand-in adapter process.
type Executor struct {
	t   testing.TB
	PID int
	// Execute is the execute message, once the process has been sent one.
	Execute Message

	conn      net.Conn
	writeMu   sync.Mutex
	requestID int
	received  chan Message
	gone      chan struct{}
}

// ExecutionID is the id of the execution the process was given.
func (e *Executor) ExecutionID() string {
	var params struct {
		ExecutionID string `json:"execution_id"`
	}
	_ = json.Unmarshal(e.Execute.Params, &params)
	return params.ExecutionID
}

// Send writes a notification to the CLI, as the adapter.
func (e *Executor) Send(method string, params any) {
	e.write(map[string]any{"method": method, "params": params})
}

// SendLine writes a raw line to the CLI, as the adapter.
func (e *Executor) SendLine(line string) {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	_, _ = e.conn.Write([]byte(line + "\n"))
}

// Request writes a request to the CLI, as the adapter, returning its id.
func (e *Executor) Request(method string, params any) int {
	e.writeMu.Lock()
	e.requestID++
	id := e.requestID
	e.writeMu.Unlock()
	e.write(map[string]any{"id": id, "method": method, "params": params})
	return id
}

func (e *Executor) write(msg any) {
	data, err := json.Marshal(msg)
	if err != nil {
		e.t.Errorf("encoding %v: %v", msg, err)
		return
	}
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	_, _ = e.conn.Write(append(data, '\n'))
}

// Next waits for the next line the CLI sends the process.
func (e *Executor) Next(t testing.TB) Message {
	t.Helper()
	select {
	case msg, ok := <-e.received:
		if !ok {
			t.Fatal("the process was stopped while a message was expected")
		}
		return msg
	case <-time.After(Wait):
		t.Fatal("the CLI sent the process nothing")
	}
	return Message{}
}

// Expect waits for the next notification with the given method, skipping
// anything else.
func (e *Executor) Expect(t testing.TB, method string) Message {
	t.Helper()
	for {
		msg := e.Next(t)
		if msg.ID == nil && msg.Method == method {
			return msg
		}
	}
}

// Response waits for the response to the request with the given id,
// skipping anything else.
func (e *Executor) Response(t testing.TB, id int) Message {
	t.Helper()
	for {
		msg := e.Next(t)
		if msg.ID != nil && *msg.ID == id {
			return msg
		}
	}
}

// Call sends a request and waits for its response.
func (e *Executor) Call(t testing.TB, method string, params any) Message {
	t.Helper()
	return e.Response(t, e.Request(method, params))
}

// Pending reports whether the CLI has sent the process anything not yet
// read.
func (e *Executor) Pending() bool {
	return len(e.received) > 0
}

// Exit ends the process normally, after anything already sent.
func (e *Executor) Exit() {
	_ = e.conn.Close()
}

// WaitStopped waits until the process has gone: its stdin closed by the
// CLI, or killed.
func (e *Executor) WaitStopped(t testing.TB) {
	t.Helper()
	select {
	case <-e.gone:
	case <-time.After(Wait):
		t.Fatal("the process wasn't stopped")
	}
}

// Stopped reports whether the process has gone.
func (e *Executor) Stopped() bool {
	select {
	case <-e.gone:
		return true
	default:
		return false
	}
}
