package api

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Engine message types (engine -> client)
const (
	MsgTypeSession = 0 // [0, session_id, [execution_ids...]]
	MsgTypeCommand = 1 // [1, {command: string, params: []}]
	MsgTypeSuccess = 2 // [2, request_id, result]
	MsgTypeError   = 3 // [3, request_id, error]
)

// SessionMessage represents a session message from the engine
type SessionMessage struct {
	SessionID    string
	ExecutionIDs []string
}

// Request represents an outgoing request to the engine
type Request struct {
	Request string `json:"request"`
	Params  []any  `json:"params,omitempty"`
	ID      *int   `json:"id,omitempty"`
}

// CommandMessage represents a command from the engine
type CommandMessage struct {
	Command string `json:"command"`
	Params  []any  `json:"params,omitempty"`
}

// ParseEngineMessage parses a message from the engine
func ParseEngineMessage(data []byte) (msgType int, payload any, err error) {
	var msg []json.RawMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return 0, nil, fmt.Errorf("failed to parse engine message: %w", err)
	}

	if len(msg) < 2 {
		return 0, nil, fmt.Errorf("invalid message format: too few elements")
	}

	if err := json.Unmarshal(msg[0], &msgType); err != nil {
		return 0, nil, fmt.Errorf("failed to parse message type: %w", err)
	}

	switch msgType {
	case MsgTypeSession:
		var sessionID string
		if err := json.Unmarshal(msg[1], &sessionID); err != nil {
			return 0, nil, fmt.Errorf("failed to parse session ID: %w", err)
		}
		var executionIDs []string
		if len(msg) >= 3 {
			if err := json.Unmarshal(msg[2], &executionIDs); err != nil {
				return 0, nil, fmt.Errorf("failed to parse execution IDs: %w", err)
			}
		}
		return msgType, SessionMessage{SessionID: sessionID, ExecutionIDs: executionIDs}, nil

	case MsgTypeCommand:
		var cmd CommandMessage
		if err := json.Unmarshal(msg[1], &cmd); err != nil {
			return 0, nil, fmt.Errorf("failed to parse command: %w", err)
		}
		return msgType, cmd, nil

	case MsgTypeSuccess:
		if len(msg) < 3 {
			return 0, nil, fmt.Errorf("invalid success message: missing fields")
		}
		var requestID int
		if err := json.Unmarshal(msg[1], &requestID); err != nil {
			return 0, nil, fmt.Errorf("failed to parse request ID: %w", err)
		}
		var result any
		if err := json.Unmarshal(msg[2], &result); err != nil {
			return 0, nil, fmt.Errorf("failed to parse result: %w", err)
		}
		return msgType, SuccessResponse{RequestID: requestID, Result: result}, nil

	case MsgTypeError:
		if len(msg) < 3 {
			return 0, nil, fmt.Errorf("invalid error message: missing fields")
		}
		var requestID int
		if err := json.Unmarshal(msg[1], &requestID); err != nil {
			return 0, nil, fmt.Errorf("failed to parse request ID: %w", err)
		}
		var errMsg any
		if err := json.Unmarshal(msg[2], &errMsg); err != nil {
			return 0, nil, fmt.Errorf("failed to parse error: %w", err)
		}
		// Some errors say more: which limit was reached, say.
		var details map[string]any
		if len(msg) > 3 {
			_ = json.Unmarshal(msg[3], &details)
		}
		return msgType, ErrorResponse{RequestID: requestID, Error: errMsg, Details: details}, nil

	default:
		return 0, nil, fmt.Errorf("unknown message type: %d", msgType)
	}
}

// SuccessResponse represents a successful response from the engine
type SuccessResponse struct {
	RequestID int
	Result    any
}

// ErrorResponse represents an error response from the engine
type ErrorResponse struct {
	RequestID int
	Error     any
	Details   map[string]any
}

// describe gives the error as it's shown: its code, with any details after it
// in a fixed order, as in "limit_exceeded (limit: runSteps, max: 1000)".
func (r ErrorResponse) describe() any {
	if len(r.Details) == 0 {
		return r.Error
	}
	keys := make([]string, 0, len(r.Details))
	for key := range r.Details {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, key := range keys {
		parts[i] = fmt.Sprintf("%s: %v", key, r.Details[key])
	}
	return fmt.Sprintf("%v (%s)", r.Error, strings.Join(parts, ", "))
}

// Value types for serialized data
type ValueType string

const (
	ValueTypeRaw  ValueType = "raw"
	ValueTypeBlob ValueType = "blob"
)

// Value represents a serialized value from the engine
type Value struct {
	Type ValueType
	// For raw values
	Content any
	// For blob values
	Key  string
	Size int64
	// References for both types
	References []Reference
}

// Reference types
type ReferenceType string

const (
	RefTypeExecution ReferenceType = "execution"
	RefTypeAsset     ReferenceType = "asset"
	RefTypeFragment  ReferenceType = "fragment"
	RefTypeInput     ReferenceType = "input"
)

// Reference represents a reference to an execution, asset, or fragment
type Reference struct {
	Type ReferenceType
	// For execution references
	ExecutionID string
	Module      string
	Target      string
	// For asset references
	AssetID    string
	Name       string
	TotalCount int
	TotalSize  int64
	// For input references
	InputID string
	// For fragment references
	Serializer string
	BlobKey    string
	Size       int64
	Metadata   map[string]any
}

// ParseExecutionID parses an execution external ID ("runId:stepNum:attempt")
// into its component parts.
func ParseExecutionID(executionID string) (runID string, stepID string, attempt int) {
	parts := strings.SplitN(executionID, ":", 3)
	if len(parts) == 3 {
		runID = parts[0]
		stepID = parts[0] + ":" + parts[1]
		a, _ := strconv.Atoi(parts[2])
		attempt = a
	}
	return
}

// ParseValue parses a value from engine format
func ParseValue(data []any) (*Value, error) {
	if len(data) < 1 {
		return nil, fmt.Errorf("empty value")
	}

	typeStr, ok := data[0].(string)
	if !ok {
		return nil, fmt.Errorf("invalid value type")
	}

	switch typeStr {
	case "raw":
		if len(data) < 3 {
			return nil, fmt.Errorf("invalid raw value: missing fields")
		}
		refs, err := parseReferences(data[2])
		if err != nil {
			return nil, err
		}
		return &Value{
			Type:       ValueTypeRaw,
			Content:    data[1],
			References: refs,
		}, nil

	case "blob":
		if len(data) < 4 {
			return nil, fmt.Errorf("invalid blob value: missing fields")
		}
		key, _ := data[1].(string)
		size, _ := data[2].(float64)
		refs, err := parseReferences(data[3])
		if err != nil {
			return nil, err
		}
		return &Value{
			Type:       ValueTypeBlob,
			Key:        key,
			Size:       int64(size),
			References: refs,
		}, nil

	default:
		return nil, fmt.Errorf("unknown value type: %s", typeStr)
	}
}

func parseReferences(data any) ([]Reference, error) {
	arr, ok := data.([]any)
	if !ok {
		return nil, fmt.Errorf("references must be an array")
	}

	refs := make([]Reference, 0, len(arr))
	for _, item := range arr {
		ref, err := ParseReference(item.([]any))
		if err != nil {
			return nil, err
		}
		refs = append(refs, *ref)
	}
	return refs, nil
}

// ParseReference parses a reference from engine format
func ParseReference(data []any) (*Reference, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("invalid reference: too short")
	}

	typeStr, ok := data[0].(string)
	if !ok {
		return nil, fmt.Errorf("invalid reference type")
	}

	switch typeStr {
	case "execution":
		// ["execution", execution_id, module, target]
		if len(data) < 4 {
			return nil, fmt.Errorf("invalid execution reference")
		}
		return &Reference{
			Type:        RefTypeExecution,
			ExecutionID: getString(data[1]),
			Module:      getString(data[2]),
			Target:      getString(data[3]),
		}, nil

	case "asset":
		// ["asset", external_id, name, total_count, total_size]
		if len(data) < 5 {
			return nil, fmt.Errorf("invalid asset reference")
		}
		totalCount, _ := data[3].(float64)
		totalSize, _ := data[4].(float64)
		return &Reference{
			Type:       RefTypeAsset,
			AssetID:    getString(data[1]),
			Name:       getString(data[2]),
			TotalCount: int(totalCount),
			TotalSize:  int64(totalSize),
		}, nil

	case "input":
		// ["input", input_external_id]
		return &Reference{
			Type:    RefTypeInput,
			InputID: getString(data[1]),
		}, nil

	case "fragment":
		// ["fragment", serializer, blob_key, size, metadata]
		if len(data) < 5 {
			return nil, fmt.Errorf("invalid fragment reference")
		}
		size, _ := data[3].(float64)
		metadata, _ := data[4].(map[string]any)
		return &Reference{
			Type:       RefTypeFragment,
			Serializer: getString(data[1]),
			BlobKey:    getString(data[2]),
			Size:       int64(size),
			Metadata:   metadata,
		}, nil

	default:
		return nil, fmt.Errorf("unknown reference type: %s", typeStr)
	}
}

func getString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case float64:
		if val == float64(int64(val)) {
			return fmt.Sprintf("%d", int64(val))
		}
		return fmt.Sprintf("%g", val)
	default:
		return ""
	}
}
