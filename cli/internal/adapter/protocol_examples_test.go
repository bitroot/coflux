package adapter

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// The adapter protocol is written down in adapters/protocol: a JSON Schema
// and, for every message, examples taken from real traffic. These tests hold
// the Go types to the examples, so that renaming a field on this side fails
// here rather than silently dropping it on the wire:
//
//   - every message the CLI receives decodes into its Go type with unknown
//     fields refused;
//   - every message the CLI sends decodes into its Go type the same way, and
//     encodes back to exactly the example.
//
// The adapter-side checks (the conformance kit) and the end-to-end suite
// hold the other implementations to the same schema.

const examplesDir = "../../../adapters/protocol/examples"

// receivedTypes maps each message the CLI receives to the Go value its
// params, or a part of them, are decoded into. The path names the part: ""
// for the whole of params.
var receivedTypes = map[string]struct {
	path string
	new  func() any
}{
	"ready":              {"", func() any { return &ReadyParams{} }},
	"execution_result":   {"result", func() any { return &Value{} }},
	"execution_error":    {"error", func() any { return &ErrorDetail{} }},
	"checkpoint_update":  {"", func() any { return &CheckpointUpdateParams{} }},
	"register_group":     {"", func() any { return &RegisterGroupParams{} }},
	"stream_append":      {"", func() any { return &StreamAppendParams{} }},
	"stream_close":       {"", func() any { return &StreamCloseParams{} }},
	"stream_subscribe":   {"", func() any { return &StreamSubscribeParams{} }},
	"stream_ack":         {"", func() any { return &StreamAckParams{} }},
	"stream_unsubscribe": {"", func() any { return &StreamUnsubscribeParams{} }},
	"submit_execution":   {"", func() any { return &SubmitExecutionParams{} }},
	"select":             {"", func() any { return &SelectParams{} }},
	"persist_asset":      {"", func() any { return &PersistAssetParams{} }},
	"get_asset":          {"", func() any { return &GetAssetParams{} }},
	"catalog_publish":    {"", func() any { return &CatalogPublishParams{} }},
	"catalog_get":        {"", func() any { return &CatalogGetParams{} }},
	"download_blob":      {"", func() any { return &DownloadBlobParams{} }},
	"upload_blob":        {"", func() any { return &UploadBlobParams{} }},
	"suspend":            {"", func() any { return &SuspendParams{} }},
	"cancel":             {"", func() any { return &CancelParams{} }},
	"submit_input":       {"", func() any { return &SubmitInputParams{} }},
	"flush":              {"", func() any { return &FlushParams{} }},
	"stream_register":    {"", func() any { return &StreamRegisterParams{} }},
}

// untypedReceived are messages the CLI receives that this package has no
// type for: the pool decodes them into structs of its own.
var untypedReceived = map[string]bool{
	"log":           true,
	"define_metric": true,
	"metric":        true,
}

// sentTypes maps each message the CLI sends to the Go value it is built
// from. Responses are named "response.<request method>".
var sentTypes = map[string]func() any{
	"execute":                  func() any { return &ExecuteRequest{} },
	"response.stream_register": func() any { return &responseOf[StreamRegisterResult]{} },
	"response.catalog_get":     func() any { return &responseOf[catalogGetResult]{} },
}

// untypedSent are messages the CLI builds as maps, with no Go type to hold
// to the examples: the pushes forwarded from the engine, and the results of
// most requests.
var untypedSent = map[string]bool{
	"stream_items":       true,
	"stream_closed":      true,
	"stream_demand":      true,
	"stream_force_close": true,
	"response":           true,
}

// responseOf is a Response with its result typed, as the pool builds it.
type responseOf[T any] struct {
	ID     int        `json:"id"`
	Result T          `json:"result"`
	Error  *ErrorInfo `json:"error,omitempty"`
}

// catalogGetResult is the catalog_get result as the pool builds it.
type catalogGetResult struct {
	Version *CatalogGetResult `json:"version"`
}

type example struct {
	name string // e.g. "select.poll"
	data []byte
}

func readExamples(t *testing.T, dir string) []example {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(examplesDir, dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatalf("no examples in %s", filepath.Join(examplesDir, dir))
	}
	sort.Strings(paths)
	examples := make([]example, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		examples = append(examples, example{strings.TrimSuffix(filepath.Base(path), ".json"), data})
	}
	return examples
}

func decodeStrict(data []byte, into any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	return decoder.Decode(into)
}

func TestReceivedExamplesDecodeIntoTheirTypes(t *testing.T) {
	for _, ex := range readExamples(t, "adapter") {
		t.Run(ex.name, func(t *testing.T) {
			var envelope struct {
				ID     *int                       `json:"id"`
				Method string                     `json:"method"`
				Params map[string]json.RawMessage `json:"params"`
			}
			if err := decodeStrict(ex.data, &envelope); err != nil {
				t.Fatalf("envelope: %v", err)
			}
			if prefix := strings.SplitN(ex.name, ".", 2)[0]; envelope.Method != prefix {
				t.Fatalf("example %s holds a %q message", ex.name, envelope.Method)
			}
			if untypedReceived[envelope.Method] {
				t.Skipf("%s is decoded outside this package", envelope.Method)
			}
			target, ok := receivedTypes[envelope.Method]
			if !ok {
				t.Fatalf("no Go type for %q: add it to receivedTypes (or untypedReceived)", envelope.Method)
			}
			part, err := json.Marshal(envelope.Params)
			if err != nil {
				t.Fatal(err)
			}
			if target.path != "" {
				part = envelope.Params[target.path]
			}
			value := target.new()
			if err := decodeStrict(part, value); err != nil {
				t.Errorf("%s doesn't decode into %T: %v\n%s", ex.name, value, err, part)
			}
		})
	}
}

func TestManifestExamplesDecodeIntoTheirType(t *testing.T) {
	for _, ex := range readExamples(t, "manifest") {
		t.Run(ex.name, func(t *testing.T) {
			var manifest DiscoveryManifest
			if err := decodeStrict(ex.data, &manifest); err != nil {
				t.Fatalf("doesn't decode into DiscoveryManifest: %v", err)
			}
			if len(manifest.Targets) == 0 {
				t.Fatal("no targets decoded")
			}
		})
	}
}

func TestSentExamplesAreWhatTheirTypesEncode(t *testing.T) {
	for _, ex := range readExamples(t, "cli") {
		t.Run(ex.name, func(t *testing.T) {
			parts := strings.SplitN(ex.name, ".", 3)
			key := parts[0]
			if key == "response" && len(parts) > 1 {
				if _, ok := sentTypes["response."+parts[1]]; ok {
					key = "response." + parts[1]
				}
			}
			newValue, ok := sentTypes[key]
			if !ok {
				if untypedSent[parts[0]] {
					t.Skipf("%s is built as a map, not from a type", parts[0])
				}
				t.Fatalf("no Go type for %q: add it to sentTypes (or untypedSent)", key)
			}
			value := newValue()
			if err := decodeStrict(ex.data, value); err != nil {
				t.Fatalf("doesn't decode into %T: %v", value, err)
			}
			encoded, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			var want, got any
			if err := json.Unmarshal(ex.data, &want); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(encoded, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(want, got) {
				t.Errorf("%T encodes differently from the example\n want: %s\n  got: %s", value, compact(ex.data), encoded)
			}
		})
	}
}

// TestSendExecuteWritesTheExample builds an execute message the way the
// pool does, through SendExecute, and compares the line written with the
// example.
func TestSendExecuteWritesTheExample(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(examplesDir, "cli", "execute.streams.json"))
	if err != nil {
		t.Fatal(err)
	}
	var msg ExecuteRequest
	if err := decodeStrict(data, &msg); err != nil {
		t.Fatal(err)
	}
	p := msg.Params

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	exec := &Executor{stdin: writer}
	if err := exec.SendExecute(p.ExecutionID, p.Module, p.Target, p.Arguments, p.WorkingDir, p.Streams, p.Checkpoints); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	line, err := readAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	var want, got any
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(line, &got); err != nil {
		t.Fatalf("not one JSON line: %v\n%s", err, line)
	}
	if !reflect.DeepEqual(want, got) {
		t.Errorf("SendExecute writes something else\n want: %s\n  got: %s", compact(data), line)
	}
	if !bytes.HasSuffix(line, []byte("\n")) || bytes.Count(line, []byte("\n")) != 1 {
		t.Errorf("not a single newline-terminated line: %q", line)
	}
}

func readAll(f *os.File) ([]byte, error) {
	var buf bytes.Buffer
	_, err := buf.ReadFrom(f)
	return buf.Bytes(), err
}

func compact(data []byte) string {
	var buf bytes.Buffer
	if err := json.Compact(&buf, data); err != nil {
		return string(data)
	}
	return buf.String()
}
