package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/bitroot/coflux/cli/internal/tags"
	"github.com/bitroot/coflux/cli/internal/version"
)

// reasonText renders the engine's validation vocabulary. Anything not
// listed is printed as-is, so a new reason degrades to its own name
// rather than disappearing.
var reasonText = map[string]string{
	"required":      "required",
	"invalid":       "invalid",
	"invalid_name":  "not a valid name",
	"malformed":     "malformed",
	"too_long":      "too long",
	"too_many":      "too many",
	"out_of_range":  "out of range",
	"unknown_value": "not one of the accepted values",
	"exclusive":     "cannot be combined with the other field given",
	"reserved":      "uses a reserved name",
	"unsupported":   "not available on this engine",
	"unknown_field": "not a known setting",
}

// flattenDetails turns the engine's nested `details` into one line per
// field: {"pools": {"mypool": {"launcher": {"region": "required"}}}}
// becomes "pools.mypool.launcher.region: required".
func flattenDetails(prefix string, details map[string]any) []string {
	var lines []string
	for key, value := range details {
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		switch v := value.(type) {
		case map[string]any:
			lines = append(lines, flattenDetails(path, v)...)
		case string:
			text, ok := reasonText[v]
			if !ok {
				text = v
			}
			lines = append(lines, fmt.Sprintf("%s: %s", path, text))
		default:
			lines = append(lines, fmt.Sprintf("%s: %v", path, v))
		}
	}
	return lines
}

// apiError renders an error response. The engine names the field it
// rejected and why, so print that rather than the raw JSON: a bad region
// in a pool's launcher reads as
//
//	bad request
//	  pools.mypool.launcher.region: required
func apiError(statusCode int, body []byte) error {
	var parsed struct {
		Error   string         `json:"error"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	}
	if json.Unmarshal(body, &parsed) != nil || parsed.Error == "" {
		return fmt.Errorf("HTTP %d: %s", statusCode, string(body))
	}

	if parsed.Error == "check_failed" {
		if wont := poolsWontLaunch(parsed.Details); wont != nil {
			return wont
		}
	}

	// The error code is left as-is: it is a stable identifier that scripts
	// and tests match on, and the detail lines below carry the prose.
	headline := parsed.Error
	if parsed.Message != "" {
		headline += ": " + parsed.Message
	}

	lines := flattenDetails("", parsed.Details)
	if len(lines) == 0 {
		return errors.New(headline)
	}
	sort.Strings(lines)
	return fmt.Errorf("%s\n  %s", headline, strings.Join(lines, "\n  "))
}

// errorFor renders an error response, as apiError does. A request refused
// for want of a token that was never sent says so as well: "unauthorized"
// alone doesn't say that nothing was set up to give one.
func (c *Client) errorFor(statusCode int, body []byte) error {
	err := apiError(statusCode, body)
	if statusCode == http.StatusUnauthorized && c.token == "" {
		return fmt.Errorf("%w\n  no token was sent: set a team to authenticate through Studio (--team, COFLUX_TEAM, or team in coflux.toml), or give a token (--token)", err)
	}
	return err
}

// Client provides HTTP API access to the Coflux engine
type Client struct {
	baseURL string
	token   string
	client  *http.Client
}

// WantsToken reports whether the engine refuses a request that comes without
// a token: one with authentication off doesn't, and one that can't be reached
// isn't known to.
func (c *Client) WantsToken(ctx context.Context) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/discover", nil)
	if err != nil {
		return false
	}
	c.setCommonHeaders(req)
	resp, err := c.client.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusUnauthorized
}

// IdentityIssuer is where the engine issues tokens from, as an OpenID Connect
// issuer, for a pool's role to trust. It's empty for an engine that doesn't
// issue any (or, before 0.13, doesn't say).
func (c *Client) IdentityIssuer(ctx context.Context) (string, error) {
	var result struct {
		IdentityIssuer string `json:"identityIssuer"`
	}
	if err := c.get(ctx, "/api/discover", nil, &result); err != nil {
		return "", err
	}
	return result.IdentityIssuer, nil
}

// NewClient creates a new API client
func NewClient(host string, secure bool, token string) *Client {
	scheme := "http"
	if secure {
		scheme = "https"
	}
	return &Client{
		baseURL: fmt.Sprintf("%s://%s", scheme, host),
		token:   token,
		client:  &http.Client{},
	}
}

// CreateSession creates a new worker session
func (c *Client) CreateSession(ctx context.Context, workspaceID string, provides tags.Set, accepts tags.Set) (string, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
	}
	if provides != nil {
		body["provides"] = provides
	}
	if accepts != nil {
		body["accepts"] = accepts
	}

	var result struct {
		SessionID string `json:"sessionId"`
	}

	if _, err := c.post(ctx, "/api/create_session", body, &result); err != nil {
		return "", err
	}

	return result.SessionID, nil
}

// RegisterManifests registers workflow manifests
func (c *Client) RegisterManifests(ctx context.Context, workspaceID string, manifests map[string]map[string]any) error {
	body := map[string]any{
		"workspaceId": workspaceID,
		"manifests":   manifests,
	}

	_, err := c.post(ctx, "/api/register_manifests", body, nil)
	return err
}

// SubmitResult contains the IDs returned from submitting a workflow
type SubmitResult struct {
	RunID       string `json:"runId"`
	StepID      string `json:"stepId"`
	ExecutionID string `json:"executionId"`
}

// SubmitWorkflow submits a workflow for execution
func (c *Client) SubmitWorkflow(ctx context.Context, workspaceID, module, target string, arguments [][]any, options map[string]any) (*SubmitResult, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
		"module":      module,
		"target":      target,
		"arguments":   arguments,
	}
	maps.Copy(body, options)

	var result SubmitResult
	if _, err := c.post(ctx, "/api/submit_workflow", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// GetManifests retrieves the latest manifests for a workspace
func (c *Client) GetManifests(ctx context.Context, workspaceID string) (map[string]any, error) {
	return c.CaptureTopic(ctx, "workspaces/"+workspaceID+"/manifests")
}

// GetWorkflow retrieves a workflow definition
func (c *Client) GetWorkflow(ctx context.Context, workspaceID, module, target string) (map[string]any, error) {
	result, err := c.CaptureTopic(ctx, "workspaces/"+workspaceID+"/workflows/"+module+"/"+target)
	if err != nil {
		return nil, err
	}
	// Flatten configuration into top level for callers that expect it there
	if config, ok := result["configuration"].(map[string]any); ok {
		for k, v := range config {
			result[k] = v
		}
		delete(result, "configuration")
	}
	return result, nil
}

// GetAssetByID retrieves asset information by ID
func (c *Client) GetAssetByID(ctx context.Context, assetID string) (map[string]any, error) {
	return c.CaptureTopic(ctx, "asset/"+assetID)
}

// Workspaces API

// GetWorkspaces lists the workspaces that haven't been archived. The topic
// includes archived ones too, which can share a name with a live one.
func (c *Client) GetWorkspaces(ctx context.Context) (map[string]map[string]any, error) {
	var result map[string]map[string]any
	if err := c.get(ctx, "/topics/workspaces", nil, &result); err != nil {
		return nil, err
	}
	maps.DeleteFunc(result, func(_ string, ws map[string]any) bool {
		return ws["state"] == "archived"
	})
	return result, nil
}

// CreateWorkspace creates a new workspace, returning its external ID
func (c *Client) CreateWorkspace(ctx context.Context, name string, baseID *string) (string, error) {
	body := map[string]any{
		"name": name,
	}
	if baseID != nil {
		body["baseId"] = *baseID
	}
	var result struct {
		ID string `json:"id"`
	}
	if _, err := c.post(ctx, "/api/create_workspace", body, &result); err != nil {
		return "", err
	}
	return result.ID, nil
}

// UpdateWorkspace updates a workspace
func (c *Client) UpdateWorkspace(ctx context.Context, workspaceID string, updates map[string]any) error {
	body := map[string]any{
		"workspaceId": workspaceID,
	}
	maps.Copy(body, updates)
	_, err := c.post(ctx, "/api/update_workspace", body, nil)
	return err
}

// ArchiveWorkspace archives a workspace
func (c *Client) ArchiveWorkspace(ctx context.Context, workspaceID string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
	}
	_, err := c.post(ctx, "/api/archive_workspace", body, nil)
	return err
}

// PauseWorkspace pauses a workspace (stops dispatching new executions)
func (c *Client) PauseWorkspace(ctx context.Context, workspaceID string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
	}
	_, err := c.post(ctx, "/api/pause_workspace", body, nil)
	return err
}

// ResumeWorkspace resumes a paused workspace
func (c *Client) ResumeWorkspace(ctx context.Context, workspaceID string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
	}
	_, err := c.post(ctx, "/api/resume_workspace", body, nil)
	return err
}

// ArchiveModule archives a module in a workspace (hides its targets)
func (c *Client) ArchiveModule(ctx context.Context, workspaceID, moduleName string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
		"moduleName":  moduleName,
	}
	_, err := c.post(ctx, "/api/archive_module", body, nil)
	return err
}

// Pools API

// GetPools lists all pools in a workspace
func (c *Client) GetPools(ctx context.Context, workspaceID string) (map[string]map[string]any, error) {
	var result map[string]map[string]any
	if err := c.get(ctx, "/topics/workspaces/"+workspaceID+"/pools", nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// GetPool gets a single pool
func (c *Client) GetPool(ctx context.Context, workspaceID, pool string) (map[string]any, error) {
	result, err := c.CaptureTopic(ctx, "workspaces/"+workspaceID+"/pools/"+pool)
	if err != nil {
		return nil, err
	}
	// Extract the pool sub-object (topic returns {pool: {...}, workers: {...}})
	if p, ok := result["pool"].(map[string]any); ok {
		return p, nil
	}
	// A pool that's been deleted still has a topic, for the workers it had,
	// with no pool in it.
	if _, ok := result["pool"]; ok {
		return nil, errors.New("not_found")
	}
	return result, nil
}

// PoolsWontLaunch is a save of pools that the engine refused, because a
// launcher said a pool wouldn't launch as the save would leave it: each such
// pool, with the error a launch would fail with, and what its launcher said.
// Nothing was changed.
type PoolsWontLaunch struct {
	Pools map[string]PoolCheckFailure
}

type PoolCheckFailure struct {
	Error  string
	Detail string
}

func (e *PoolsWontLaunch) Error() string {
	names := make([]string, 0, len(e.Pools))
	for name := range e.Pools {
		names = append(names, name)
	}
	sort.Strings(names)
	var lines []string
	for _, name := range names {
		lines = append(lines, fmt.Sprintf("pool '%s' wouldn't launch: %s", name, e.Pools[name].Error))
		if detail := e.Pools[name].Detail; detail != "" {
			for _, line := range strings.Split(detail, "\n") {
				lines = append(lines, "  "+line)
			}
		}
	}
	return strings.Join(lines, "\n")
}

// poolsWontLaunch reads a `check_failed` error's details, or nil if they
// aren't as expected.
func poolsWontLaunch(details map[string]any) *PoolsWontLaunch {
	pools, _ := details["pools"].(map[string]any)
	if len(pools) == 0 {
		return nil
	}
	wont := &PoolsWontLaunch{Pools: map[string]PoolCheckFailure{}}
	for name, value := range pools {
		failure, _ := value.(map[string]any)
		code, _ := failure["error"].(string)
		detail, _ := failure["detail"].(string)
		wont.Pools[name] = PoolCheckFailure{Error: code, Detail: detail}
	}
	return wont
}

// PoolSaveWarning is what the engine says of a pool it saved without its
// launcher having been asked whether it could launch (`check_unavailable`),
// with the launcher's error where it gave one.
type PoolSaveWarning struct {
	Pool   string `json:"pool"`
	Code   string `json:"code"`
	Error  string `json:"error,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// savePools makes a request that saves pools. The engine asks each launcher
// first whether it could launch a pool as the save would leave it, and
// refuses (PoolsWontLaunch) if one couldn't, unless check is false.
func (c *Client) savePools(ctx context.Context, path string, body map[string]any, check bool) ([]PoolSaveWarning, error) {
	if !check {
		body["check"] = false
	}
	var saved struct {
		Warnings []PoolSaveWarning `json:"warnings"`
	}
	if _, err := c.post(ctx, path, body, &saved); err != nil {
		return nil, err
	}
	return saved.Warnings, nil
}

// CreatePool creates a new pool (fails if it already exists)
func (c *Client) CreatePool(ctx context.Context, workspaceID, poolName string, pool any, check bool) ([]PoolSaveWarning, error) {
	return c.savePools(ctx, "/api/create_pool", map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
		"pool":        pool,
	}, check)
}

// CreatePoolFrom creates a pool from another: as that one is, or as it was at
// a version (if one's given, not zero), with a patch applied to it as
// UpdatePool applies one.
func (c *Client) CreatePoolFrom(ctx context.Context, workspaceID, poolName, from string, version int, patch any, check bool) ([]PoolSaveWarning, error) {
	source := map[string]any{"poolName": from}
	if version > 0 {
		source["version"] = version
	}
	return c.savePools(ctx, "/api/create_pool", map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
		"from":        source,
		"pool":        patch,
	}, check)
}

// UpdatePool changes a pool, or deletes it (a nil pool)
func (c *Client) UpdatePool(ctx context.Context, workspaceID, poolName string, pool any, check bool) ([]PoolSaveWarning, error) {
	return c.savePools(ctx, "/api/update_pool", map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
		"pool":        pool,
	}, check)
}

func (c *Client) DisablePool(ctx context.Context, workspaceID, poolName string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
	}
	_, err := c.post(ctx, "/api/disable_pool", body, nil)
	return err
}

// PoolVersion is one of a pool's versions: the pool as it then was (nil where
// that's deleted), who made it and when, how it came about (created, updated,
// deleted, or restored, from RestoredFrom), what it changed from the version
// before, and each time the pool was enabled or disabled while at it, newest
// first.
type PoolVersion struct {
	Version      int             `json:"version"`
	CreatedAt    int64           `json:"createdAt"`
	CreatedBy    map[string]any  `json:"createdBy"`
	Change       string          `json:"change"`
	RestoredFrom *int            `json:"restoredFrom"`
	Changes      []PoolChange    `json:"changes"`
	Pool         map[string]any  `json:"pool"`
	States       []PoolStateTime `json:"states"`
}

// PoolStateTime is a time a pool was enabled ("active") or disabled.
type PoolStateTime struct {
	State     string         `json:"state"`
	CreatedAt int64          `json:"createdAt"`
	CreatedBy map[string]any `json:"createdBy"`
}

// PoolChange is a setting that a version changed, by its path, with what it
// was and what it became: nil for one that wasn't, or isn't, set.
type PoolChange struct {
	Path   string `json:"path"`
	Before any    `json:"before"`
	After  any    `json:"after"`
}

// GetPoolVersions gets a pool's versions, newest first: at most limit of
// them, below a version if before is given (not zero). A deleted pool's are
// kept, so it's one that never existed that's not found.
func (c *Client) GetPoolVersions(ctx context.Context, workspaceID, poolName string, limit, before int) ([]PoolVersion, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
		"limit":       limit,
	}
	if before > 0 {
		body["before"] = before
	}
	var result struct {
		Versions []PoolVersion `json:"versions"`
	}
	if _, err := c.post(ctx, "/api/get_pool_versions", body, &result); err != nil {
		return nil, err
	}
	return result.Versions, nil
}

// PoolRestored is what restoring a pool did: the version it's now at, and
// whether that's a new one (it isn't if the pool was already as it was then).
type PoolRestored struct {
	Version  int               `json:"version"`
	Changed  bool              `json:"changed"`
	Warnings []PoolSaveWarning `json:"warnings"`
}

// RestorePool puts a pool back to how it was at a version, as a new version.
// It's a save like any other (see savePools), and makes a deleted pool again.
func (c *Client) RestorePool(ctx context.Context, workspaceID, poolName string, version int, check bool) (*PoolRestored, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
		"version":     version,
	}
	if !check {
		body["check"] = false
	}
	var result PoolRestored
	if _, err := c.post(ctx, "/api/restore_pool", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// RestartPool replaces a pool's workers: each is drained, and others are
// launched as there's work for them.
func (c *Client) RestartPool(ctx context.Context, workspaceID, poolName string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
	}
	_, err := c.post(ctx, "/api/restart_pool", body, nil)
	return err
}

// DrainWorker drains one of a pool's workers: it's given no more work, and
// is asked to stop once it's finished what it's running.
func (c *Client) DrainWorker(ctx context.Context, workspaceID, poolName, workerID string) error {
	return c.changeWorker(ctx, "/api/drain_worker", workspaceID, poolName, workerID)
}

// UndrainWorker puts a drained worker back into service, which the engine
// refuses once the worker has been asked to stop (`stopping`), or where it was
// drained for its pool being changed, restarted or deleted (`retired`).
func (c *Client) UndrainWorker(ctx context.Context, workspaceID, poolName, workerID string) error {
	return c.changeWorker(ctx, "/api/undrain_worker", workspaceID, poolName, workerID)
}

func (c *Client) changeWorker(ctx context.Context, path, workspaceID, poolName, workerID string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
		"workerId":    workerID,
	}
	_, err := c.post(ctx, path, body, nil)
	return err
}

// PoolCheck is what checking a pool found: whether its launcher could launch
// a worker, with the error a launch would fail with if not, what the launcher
// said, and anything the engine could see was wrong without asking it.
type PoolCheck struct {
	OK       bool               `json:"ok"`
	Error    string             `json:"error"`
	Detail   string             `json:"detail"`
	Warnings []PoolCheckWarning `json:"warnings"`
}

type PoolCheckWarning struct {
	Code   string `json:"code"`
	Detail string `json:"detail,omitempty"`
}

// CheckPool asks a pool's launcher whether it could launch a worker, without
// launching one.
func (c *Client) CheckPool(ctx context.Context, workspaceID, poolName string) (*PoolCheck, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
	}
	var result PoolCheck
	if _, err := c.post(ctx, "/api/check_pool", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// ErrConflict indicates the pool configuration has changed since the ETag was fetched.
var ErrConflict = errors.New("conflict: pool configuration has changed, re-run to see updated plan")

// GetPoolConfigsResult holds the response from GetPoolConfigs.
type GetPoolConfigsResult struct {
	Pools map[string]map[string]any
	ETag  string
}

// GetPoolConfigs retrieves all pool configs for a workspace along with an ETag.
func (c *Client) GetPoolConfigs(ctx context.Context, workspaceID string) (*GetPoolConfigsResult, error) {
	body := map[string]any{"workspaceId": workspaceID}
	var pools map[string]map[string]any
	headers, err := c.post(ctx, "/api/get_pools", body, &pools)
	if err != nil {
		return nil, err
	}
	return &GetPoolConfigsResult{Pools: pools, ETag: headers.Get("ETag")}, nil
}

// UpdatePools atomically replaces all pool configs for a workspace.
// The ifMatch parameter should be the ETag from a previous GetPoolConfigs call.
func (c *Client) UpdatePools(ctx context.Context, workspaceID string, pools map[string]map[string]any, ifMatch string, check bool) ([]PoolSaveWarning, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
		"pools":       pools,
	}
	if !check {
		body["check"] = false
	}
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/update_pools", bytes.NewReader(jsonBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", ifMatch)
	c.setCommonHeaders(req)

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	if resp.StatusCode == 412 {
		return nil, ErrConflict
	}

	if resp.StatusCode >= 400 {
		if err := checkVersionMismatch(resp.StatusCode, respBody); err != nil {
			return nil, err
		}
		return nil, c.errorFor(resp.StatusCode, respBody)
	}

	var saved struct {
		Warnings []PoolSaveWarning `json:"warnings"`
	}
	if len(respBody) > 0 {
		if err := json.Unmarshal(respBody, &saved); err != nil {
			return nil, fmt.Errorf("failed to parse response: %w", err)
		}
	}
	return saved.Warnings, nil
}

func (c *Client) EnablePool(ctx context.Context, workspaceID, poolName string, check bool) ([]PoolSaveWarning, error) {
	return c.savePools(ctx, "/api/enable_pool", map[string]any{
		"workspaceId": workspaceID,
		"poolName":    poolName,
	}, check)
}

// Tokens API

// ListTokens lists all service tokens
func (c *Client) ListTokens(ctx context.Context) ([]map[string]any, error) {
	var result map[string]map[string]any
	if err := c.get(ctx, "/topics/tokens", nil, &result); err != nil {
		return nil, err
	}
	tokens := make([]map[string]any, 0, len(result))
	for _, token := range result {
		tokens = append(tokens, token)
	}
	return tokens, nil
}

// CreateToken creates a new service token
func (c *Client) CreateToken(ctx context.Context, name string, workspaces []string) (string, error) {
	body := map[string]any{}
	if name != "" {
		body["name"] = name
	}
	if workspaces != nil {
		body["workspaces"] = workspaces
	}

	var result struct {
		Token string `json:"token"`
	}
	if _, err := c.post(ctx, "/api/create_token", body, &result); err != nil {
		return "", err
	}
	return result.Token, nil
}

// RevokeToken revokes a service token
func (c *Client) RevokeToken(ctx context.Context, externalID string) error {
	body := map[string]any{
		"externalId": externalID,
	}
	_, err := c.post(ctx, "/api/revoke_token", body, nil)
	return err
}

// Secrets API

// SetSecretsResult is what the engine says about the secrets it has set -
// one entry per secret and workspace pattern its value was stored for.
type SetSecretsResult struct {
	Secrets []struct {
		Name       string `json:"name"`
		Workspaces string `json:"workspaces"`
		Version    int    `json:"version"`
	} `json:"secrets"`
}

// SetSecrets sets secrets' values, by name, for each of the given workspace
// patterns. They're set together, or none is.
func (c *Client) SetSecrets(ctx context.Context, workspaces []string, values map[string]string) (*SetSecretsResult, error) {
	body := map[string]any{"values": values, "workspaces": workspaces}
	var result SetSecretsResult
	if _, err := c.post(ctx, "/api/set_secrets", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// DeleteSecretResult is the workspace patterns a secret was deleted from -
// those of the requested ones it was actually set for.
type DeleteSecretResult struct {
	Workspaces []string `json:"workspaces"`
}

// DeleteSecret deletes a secret from each of the given workspace patterns.
func (c *Client) DeleteSecret(ctx context.Context, workspaces []string, name string) (*DeleteSecretResult, error) {
	body := map[string]any{"name": name, "workspaces": workspaces}
	var result DeleteSecretResult
	if _, err := c.post(ctx, "/api/delete_secret", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// ListSecrets lists the project's secrets: names, scopes and versions.
func (c *Client) ListSecrets(ctx context.Context) ([]map[string]any, error) {
	var result map[string]map[string]any
	if err := c.get(ctx, "/topics/secrets", nil, &result); err != nil {
		return nil, err
	}
	secrets := make([]map[string]any, 0, len(result))
	for _, secret := range result {
		secrets = append(secrets, secret)
	}
	return secrets, nil
}

// RerunStepResult contains the IDs returned from re-running a step
type RerunStepResult struct {
	ExecutionID string `json:"executionId"`
	Attempt     int    `json:"attempt"`
}

// RerunStep triggers a re-run of an existing step. catalog, when set, is
// the catalog snapshot the new attempt runs against ("path@n" or "latest")
// instead of the one it would inherit from the previous attempt.
func (c *Client) RerunStep(ctx context.Context, workspaceID, stepID, catalog string) (*RerunStepResult, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
		"stepId":      stepID,
	}
	if catalog != "" {
		body["catalog"] = catalog
	}
	var result RerunStepResult
	if _, err := c.post(ctx, "/api/rerun_step", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// CancelExecution cancels a running or pending execution
func (c *Client) CancelExecution(ctx context.Context, workspaceID, executionID string) error {
	body := map[string]any{
		"workspaceId": workspaceID,
		"executionId": executionID,
	}
	_, err := c.post(ctx, "/api/cancel_execution", body, nil)
	return err
}

// Catalog API

// GetCatalog lists the head of every catalog path visible from a workspace,
// optionally under a path prefix.
func (c *Client) GetCatalog(ctx context.Context, workspaceID, prefix string) ([]map[string]any, error) {
	body := map[string]any{"workspaceId": workspaceID}
	if prefix != "" {
		body["prefix"] = prefix
	}
	var result struct {
		Entries []map[string]any `json:"entries"`
	}
	if _, err := c.post(ctx, "/api/get_catalog", body, &result); err != nil {
		return nil, err
	}
	return result.Entries, nil
}

// GetCatalogVersions lists the versions at a path visible from the
// workspace, newest first. A positive `before` bounds the listing to
// numbers strictly below it, which is how a single version is looked up
// (before = n+1, limit = 1) without paging through the newer ones.
func (c *Client) GetCatalogVersions(ctx context.Context, workspaceID, path string, limit int, before int64) ([]map[string]any, error) {
	body := map[string]any{"workspaceId": workspaceID, "path": path}
	if limit > 0 {
		body["limit"] = limit
	}
	if before > 0 {
		body["before"] = before
	}
	var result struct {
		Versions []map[string]any `json:"versions"`
	}
	if _, err := c.post(ctx, "/api/get_catalog_versions", body, &result); err != nil {
		return nil, err
	}
	return result.Versions, nil
}

// PublishCatalogResult is the response to publish_catalog
type PublishCatalogResult struct {
	Version map[string]any `json:"version"`
	Created bool           `json:"created"`
}

// PublishCatalog publishes a value at a catalog path. The argument takes
// the same shape a submitted argument does: ["json", <document>] or
// ["asset", <id>].
func (c *Client) PublishCatalog(ctx context.Context, workspaceID, path string, argument []string) (*PublishCatalogResult, error) {
	body := map[string]any{
		"workspaceId": workspaceID,
		"path":        path,
		"argument":    argument,
	}
	var result PublishCatalogResult
	if _, err := c.post(ctx, "/api/publish_catalog", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// GetInput retrieves details for a specific input
func (c *Client) GetInput(ctx context.Context, inputID string) (map[string]any, error) {
	body := map[string]any{
		"inputId": inputID,
	}
	var result map[string]any
	if _, err := c.post(ctx, "/api/get_input", body, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// RespondInput submits a value in response to an input request
func (c *Client) RespondInput(ctx context.Context, inputID string, value any) error {
	body := map[string]any{
		"inputId": inputID,
		"value":   value,
	}
	_, err := c.post(ctx, "/api/respond_input", body, nil)
	return err
}

// DismissInput dismisses an input request
func (c *Client) DismissInput(ctx context.Context, inputID string) error {
	body := map[string]any{
		"inputId": inputID,
	}
	_, err := c.post(ctx, "/api/dismiss_input", body, nil)
	return err
}

// CaptureTopic captures a topic snapshot via the REST endpoint
func (c *Client) CaptureTopic(ctx context.Context, path string) (map[string]any, error) {
	var result map[string]any
	if err := c.get(ctx, "/topics/"+path, nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// HTTP helpers

func (c *Client) setCommonHeaders(req *http.Request) {
	if apiVersion := version.APIVersion(); apiVersion != "dev" {
		req.Header.Set("X-API-Version", apiVersion)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
}

func (c *Client) get(ctx context.Context, path string, params url.Values, result any) error {
	reqURL := c.baseURL + path
	if params != nil {
		reqURL += "?" + params.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	c.setCommonHeaders(req)

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		if err := checkVersionMismatch(resp.StatusCode, respBody); err != nil {
			return err
		}
		return c.errorFor(resp.StatusCode, respBody)
	}

	if result != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, result); err != nil {
			return fmt.Errorf("failed to parse response: %w", err)
		}
	}

	return nil
}

func (c *Client) post(ctx context.Context, path string, body any, result any) (http.Header, error) {
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(jsonBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	c.setCommonHeaders(req)

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		if err := checkVersionMismatch(resp.StatusCode, respBody); err != nil {
			return nil, err
		}
		return nil, c.errorFor(resp.StatusCode, respBody)
	}

	if result != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, result); err != nil {
			return nil, fmt.Errorf("failed to parse response: %w", err)
		}
	}

	return resp.Header, nil
}

// checkVersionMismatch checks if an HTTP error response is a version mismatch
// and returns a typed VersionMismatchError if so.
func checkVersionMismatch(statusCode int, body []byte) error {
	if statusCode != 409 {
		return nil
	}
	var errResp struct {
		Error   string `json:"error"`
		Details struct {
			Engine   string `json:"engine"`
			Server   string `json:"server"` // Older engines' name for engine
			Expected string `json:"expected"`
		} `json:"details"`
	}
	if json.Unmarshal(body, &errResp) == nil && errResp.Error == "version_mismatch" {
		engineVersion := errResp.Details.Engine
		if engineVersion == "" {
			engineVersion = errResp.Details.Server
		}
		return &version.VersionMismatchError{
			EngineVersion: engineVersion,
			ClientVersion: version.APIVersion(),
		}
	}
	return nil
}
