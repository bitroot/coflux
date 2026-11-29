package adapter

import (
	"encoding/json"
)

// DiscoveryManifest is the output of the discover command
type DiscoveryManifest struct {
	Targets []TargetDefinition `json:"targets"`
}

// TargetDefinition describes a discovered task or workflow
type TargetDefinition struct {
	Module      string              `json:"module"`
	Name        string              `json:"name"`
	Type        string              `json:"type"` // "task" or "workflow"
	Parameters  []Parameter         `json:"parameters"`
	Cache       *CacheConfig        `json:"cache,omitempty"`
	Retries     *RetriesConfig      `json:"retries,omitempty"`
	Defer       *DeferConfig        `json:"defer,omitempty"`
	DelayMs     *float64            `json:"delay_ms,omitempty"`
	WaitFor     any                 `json:"wait_for,omitempty"` // true or list of param indices
	Memo        any                 `json:"memo,omitempty"`     // true or list of param indices
	Requires    map[string][]string `json:"requires,omitempty"`
	Recurrent   bool                `json:"recurrent,omitempty"`
	TimeoutMs   int64               `json:"timeout_ms,omitempty"`
	Streams     *StreamsConfig      `json:"streams,omitempty"`
	Concurrency *ConcurrencyConfig  `json:"concurrency,omitempty"`
	IsStub      bool                `json:"is_stub,omitempty"`
	Instruction *string             `json:"instruction,omitempty"`
}

// StreamsConfig is the wire form of cf.Streams: default buffer + idle
// timeout for streams produced by the target. The buffer key is always
// emitted when a config is present — nil marshals as an explicit null,
// meaning "unbounded" (opted out of backpressure), which is distinct
// from the config being absent (fall back to the decorator default).
type StreamsConfig struct {
	Buffer    *int `json:"buffer"`
	TimeoutMs *int `json:"timeout_ms,omitempty"`
}

// Parameter describes a function parameter
type Parameter struct {
	Name       string  `json:"name"`
	Annotation *string `json:"annotation,omitempty"`
	Default    *string `json:"default,omitempty"` // JSON-encoded default value
}

// CacheConfig describes caching behavior
type CacheConfig struct {
	Params    any     `json:"params,omitempty"` // true or list of param indices
	MaxAgeMs  *int64  `json:"max_age_ms,omitempty"`
	Namespace *string `json:"namespace,omitempty"`
	Version   *string `json:"version,omitempty"`
}

// RetriesConfig describes retry behavior
type RetriesConfig struct {
	Limit        *int   `json:"limit,omitempty"`
	BackoffMinMs *int64 `json:"backoff_min_ms,omitempty"`
	BackoffMaxMs *int64 `json:"backoff_max_ms,omitempty"`
}

// DeferConfig describes defer behavior
type DeferConfig struct {
	Params any `json:"params,omitempty"` // true or list of param indices
}

// ConcurrencyConfig describes how many executions may run at once. The key
// the limit applies to is the namespace (defaulting server-side to
// "module:target") plus the selected argument values.
type ConcurrencyConfig struct {
	Limit     int     `json:"limit"`
	Params    any     `json:"params,omitempty"` // true or list of param indices
	Namespace *string `json:"namespace,omitempty"`
}

// ExecuteRequest is sent from CLI to executor to run a target
type ExecuteRequest struct {
	Method string               `json:"method"` // "execute"
	Params ExecuteRequestParams `json:"params"`
}

// ExecuteRequestParams contains execution parameters
type ExecuteRequestParams struct {
	ExecutionID string         `json:"execution_id"`
	Module      string         `json:"module"`
	Target      string         `json:"target"`
	Arguments   []Argument     `json:"arguments"`
	WorkingDir  string         `json:"working_dir,omitempty"`
	Streams     *StreamsConfig `json:"streams,omitempty"`
	// Checkpoints is the step's effective checkpoint state, resolved by the
	// engine and delivered eagerly so reads never need a round-trip. Values
	// take the same form as arguments — a blob-backed one has already been
	// downloaded by the worker and arrives as a local file path.
	Checkpoints map[string]*Value `json:"checkpoints,omitempty"`
}

// Argument is the same structure as Value (used for arguments to distinguish context)
type Argument = Value

// Response is sent from CLI to executor in response to a request
type Response struct {
	ID     int        `json:"id"`
	Result any        `json:"result"`
	Error  *ErrorInfo `json:"error,omitempty"`
}

// ErrorInfo describes an error in a response
type ErrorInfo struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// SelectResult represents the outcome of a select call where a handle
// resolved. A nil *SelectResult means the select wait itself expired
// without any handle resolving.
// Status is one of "ok", "error", "cancelled", "dismissed", "timeout",
// "abandoned" or "crashed" (the last three being how the resolved
// handle's execution ended).
type SelectResult struct {
	Winner *int         // index into handles
	Status string       // "ok" | "error" | "cancelled" | "dismissed" | "timeout" | "abandoned" | "crashed"
	Value  *Value       // set when Status == "ok"
	Error  *ErrorDetail // set when Status == "error"
}

// SelectHandle identifies a single handle in a select call.
type SelectHandle struct {
	Type string `json:"type"` // "execution", "input", "stream" or "catalog"
	ID   string `json:"id,omitempty"`
	// Sequence is only meaningful for a "stream" handle: the absolute
	// sequence the consumer is waiting for. Omitted for the others, which
	// resolve on their own terms.
	Sequence *int64 `json:"sequence,omitempty"`
	// Path and Number are only meaningful for a "catalog" handle: it
	// resolves with the first version at Path numbered above Number, as
	// seen from the caller's workspace.
	Path   *string `json:"path,omitempty"`
	Number *int64  `json:"number,omitempty"`
}

// RequestError is a server-side refusal with a stable code, for the cases
// the adapter distinguishes (a catalog version published outside the
// caller's workspace, say) rather than merely reports.
type RequestError struct {
	Code    string
	Message string
}

func (e *RequestError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// ReadyParams contains the ready message parameters
type ReadyParams struct {
	Version string `json:"version"`
}

// Value represents a serialized value
type Value struct {
	Type       string         `json:"type"`   // "inline" or "file"
	Format     string         `json:"format"` // serialization format
	Value      any            `json:"value,omitempty"`
	Path       string         `json:"path,omitempty"`
	Metadata   map[string]any `json:"metadata,omitempty"`
	References [][]any        `json:"references,omitempty"`
}

// ErrorDetail describes an execution error
type ErrorDetail struct {
	Type      string `json:"type"` // "exception", "cancelled", etc.
	Message   string `json:"message"`
	Traceback string `json:"traceback,omitempty"`
	Retryable *bool  `json:"retryable,omitempty"` // nil = default (true), false = don't retry
}

// SubmitExecutionParams for submit_execution request
type SubmitExecutionParams struct {
	ExecutionID string              `json:"execution_id"` // parent execution
	Module      string              `json:"module"`
	Target      string              `json:"target"`
	Type        string              `json:"type,omitempty"` // "task" or "workflow" (default: "task")
	Arguments   []Argument          `json:"arguments"`
	WaitFor     any                 `json:"wait_for,omitempty"` // reference to wait for
	GroupID     *int                `json:"group_id,omitempty"` // group to associate with
	Cache       *CacheConfig        `json:"cache,omitempty"`
	Defer       *DeferConfig        `json:"defer,omitempty"`
	Memo        any                 `json:"memo,omitempty"` // true or list of param indices
	DelayMs     *float64            `json:"delay_ms,omitempty"`
	Retries     *RetriesConfig      `json:"retries,omitempty"`
	Recurrent   bool                `json:"recurrent,omitempty"`
	Requires    map[string][]string `json:"requires,omitempty"`
	TimeoutMs   int64               `json:"timeout_ms,omitempty"`
	Streams     *StreamsConfig      `json:"streams,omitempty"`
	Concurrency *ConcurrencyConfig  `json:"concurrency,omitempty"`
}

// SelectParams for select request
type SelectParams struct {
	ExecutionID     string         `json:"execution_id"`
	Handles         []SelectHandle `json:"handles"`
	TimeoutMs       *int64         `json:"timeout_ms,omitempty"`
	Suspend         bool           `json:"suspend"`
	CancelRemaining bool           `json:"cancel_remaining,omitempty"`
}

// PersistAssetParams for persist_asset request
type PersistAssetParams struct {
	ExecutionID string            `json:"execution_id"`
	Paths       map[string]string `json:"paths,omitempty"` // Files to upload: {path within the asset: local path}
	Metadata    map[string]any    `json:"metadata,omitempty"`
	Entries     map[string][]any  `json:"entries,omitempty"` // Pre-resolved entries: {path: [blob_key, size, metadata]}
}

// GetAssetParams for get_asset request
type GetAssetParams struct {
	ExecutionID string `json:"execution_id"`
	AssetID     string `json:"asset_id"`
}

// CatalogPublishParams for catalog_publish request. Value is serialised
// the way a result is; the CLI uploads its fragments before forwarding.
type CatalogPublishParams struct {
	ExecutionID string `json:"execution_id"`
	Path        string `json:"path"`
	Value       *Value `json:"value"`
}

// CatalogGetParams for catalog_get request. Number nil asks for the latest
// version as of the execution's snapshot; set, it names a version.
type CatalogGetParams struct {
	ExecutionID string `json:"execution_id"`
	Path        string `json:"path"`
	Number      *int64 `json:"number,omitempty"`
}

// CatalogGetResult is a version as the adapter sees it: its number and
// its value.
type CatalogGetResult struct {
	Number int64  `json:"number"`
	Value  *Value `json:"value"`
}

// SuspendParams for suspend request
type SuspendParams struct {
	ExecutionID  string `json:"execution_id"`
	ExecuteAfter *int64 `json:"execute_after,omitempty"` // timestamp in ms
	// StreamWait, when set, holds the successor until the stream reaches
	// the given sequence (or closes) — a consumer that suspended partway
	// through iterating, rather than one waiting on the clock.
	StreamWait *StreamWait `json:"stream_wait,omitempty"`
	// CatalogWait, when set, holds the successor until the catalog path has
	// a version newer than the suspending execution could see — an
	// execution that asked for the next version.
	CatalogWait *CatalogWait `json:"catalog_wait,omitempty"`
}

// StreamWait names the stream and absolute sequence a suspended consumer
// is waiting for.
type StreamWait struct {
	StreamID string `json:"stream_id"`
	Sequence int64  `json:"sequence"`
}

// CatalogWait names the catalog path a suspended execution is waiting on.
// The position to wait past is the execution's own view, which the engine
// knows, so only the path travels.
type CatalogWait struct {
	Path string `json:"path"`
}

// CancelParams for cancel request
type CancelParams struct {
	ExecutionID string         `json:"execution_id"`
	Handles     []SelectHandle `json:"handles"`
}

// CheckpointUpdateParams for the checkpoint_update notification.
// Set carries names assigned a new value; Reset carries names cleared back to
// their declared default. A name appears in at most one of the two — the
// adapter tracks the net effect, so a set followed by a reset arrives only as
// a reset.
type CheckpointUpdateParams struct {
	ExecutionID string            `json:"execution_id"`
	Set         map[string]*Value `json:"set,omitempty"`
	Reset       []string          `json:"reset,omitempty"`
}

// FlushParams for the flush request. Flushes everything buffered on the
// execution's behalf — checkpoints, metrics and logs — and only responds once
// it has reached the engine, giving the adapter an explicit durability
// boundary.
type FlushParams struct {
	ExecutionID string `json:"execution_id"`
}

// RegisterGroupParams for register_group notification. Concurrency caps how
// many of the group's children run at once; 0 (or absent) means no limit.
type RegisterGroupParams struct {
	ExecutionID string  `json:"execution_id"`
	GroupID     int     `json:"group_id"`
	Name        *string `json:"name,omitempty"`
	Concurrency int     `json:"concurrency,omitempty"`
}

// StreamRegisterParams for the stream_register request. Position is the
// order in which the execution registered the stream (its k-th, from 0);
// the engine allocates the stream's index within its step and replies
// with a StreamRegisterResult. Buffer is the optional backpressure
// budget; nil means unbounded (no flow control). TimeoutMs is the
// optional idle-timeout budget (milliseconds) — nil disables it.
type StreamRegisterParams struct {
	ExecutionID string `json:"execution_id"`
	Position    int    `json:"position"`
	Buffer      *int   `json:"buffer,omitempty"`
	TimeoutMs   *int   `json:"timeout_ms,omitempty"`
}

// StreamRegisterResult is the reply to stream_register. ID is the
// stream's id (`<run>:<step>_<index>`); Index is its index within the
// step, which appends, closes and demand grants carry from then on; Head
// is the last sequence already in the stream — -1 for a new stream, or
// the resume point when the registration continues a stream paused by a
// suspend (the producer sequences from Head+1).
type StreamRegisterResult struct {
	ID    string `json:"id"`
	Index int    `json:"index"`
	Head  int    `json:"head"`
}

// StreamAppendParams for stream_append notification.
// Sequence is worker-assigned, monotonic per stream — it identifies the
// item within its stream.
type StreamAppendParams struct {
	ExecutionID string `json:"execution_id"`
	Index       int    `json:"index"`
	Sequence    int    `json:"sequence"`
	Value       *Value `json:"value"`
}

// StreamCloseParams for stream_close notification. Error is present only
// when the producer's generator raised an exception.
type StreamCloseParams struct {
	ExecutionID string            `json:"execution_id"`
	Index       int               `json:"index"`
	Error       *StreamCloseError `json:"error,omitempty"`
}

// StreamCloseError describes an error that terminated a stream.
type StreamCloseError struct {
	Type      string `json:"type"`
	Message   string `json:"message"`
	Traceback string `json:"traceback"`
}

// StreamSubscribeParams for stream_subscribe notification. `StreamID`
// is the stream's id (`<run>:<step>_<index>`). `Stride` (when present)
// restricts which sequence positions are delivered: the positions
// `start, start+step, start+2·step, …` up to (but not including) `stop`.
// Any chain of slice/partition/stride calls on the consumer side
// composes into a single stride before the wire. `Prefetch` is the
// adapter's delivery window: the engine won't send more than this many
// items beyond what the adapter has acknowledged.
type StreamSubscribeParams struct {
	ExecutionID    string         `json:"execution_id"` // consumer
	SubscriptionID int            `json:"subscription_id"`
	StreamID       string         `json:"stream_id"`
	FromSequence   int            `json:"from_sequence"`
	Stride         map[string]any `json:"stride,omitempty"`
	Prefetch       int            `json:"prefetch"`
}

// StreamAckParams for stream_ack notification. `Count` and `Sequence`
// are cumulative: how many items the consumer has finished processing,
// and the highest sequence among them. Cumulative rather than
// incremental so a retransmit after a reconnect is idempotent and a
// dropped ack is corrected by the next one.
type StreamAckParams struct {
	ExecutionID    string `json:"execution_id"` // consumer
	SubscriptionID int    `json:"subscription_id"`
	Count          int    `json:"count"`
	Sequence       int    `json:"sequence"`
}

// StreamUnsubscribeParams for stream_unsubscribe notification.
type StreamUnsubscribeParams struct {
	ExecutionID    string `json:"execution_id"`
	SubscriptionID int    `json:"subscription_id"`
}

// DownloadBlobParams for download_blob request. Offset and length are
// optional: with neither, the whole blob is downloaded.
type DownloadBlobParams struct {
	ExecutionID string `json:"execution_id"`
	BlobKey     string `json:"blob_key"`
	TargetPath  string `json:"target_path"`
	Offset      *int64 `json:"offset,omitempty"`
	Length      *int64 `json:"length,omitempty"`
}

// UploadBlobParams for upload_blob request
type UploadBlobParams struct {
	ExecutionID string `json:"execution_id"`
	SourcePath  string `json:"source_path"`
}

// SubmitInputParams for submit_input request
type SubmitInputParams struct {
	ExecutionID  string              `json:"execution_id"`
	Template     string              `json:"template"`
	Placeholders map[string]*Value   `json:"placeholders,omitempty"`
	Schema       *string             `json:"schema,omitempty"` // JSON Schema as string
	Key          *string             `json:"key,omitempty"`
	Title        *string             `json:"title,omitempty"`
	Actions      []string            `json:"actions,omitempty"` // [respond_label, dismiss_label]
	Initial      any                 `json:"initial,omitempty"` // Plain JSON initial values
	Requires     map[string][]string `json:"requires,omitempty"`
}

// ParseMessage parses a JSON message from the executor
func ParseMessage(data []byte) (method string, id *int, params json.RawMessage, err error) {
	var msg struct {
		Method string          `json:"method"`
		ID     *int            `json:"id"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(data, &msg); err != nil {
		return "", nil, nil, err
	}
	return msg.Method, msg.ID, msg.Params, nil
}
