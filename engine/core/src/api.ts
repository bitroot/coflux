// The HTTP API.

import { type AssetEntries, assetExists, putAsset } from "./assets.ts";
import { type Access, coversAny } from "./auth.ts";
import { queueFull } from "./caps.ts";
import {
  catalogOption,
  heads,
  missingAsset,
  publish as publishCatalog,
  validPath,
  versions,
} from "./catalog.ts";
import {
  type Check,
  array,
  boolean,
  cache,
  checkFields,
  concurrency,
  defer,
  indexes,
  integer,
  manifests,
  retries,
  streams,
  string,
  tags,
} from "./fields.ts";
import { sha256 } from "./hash.ts";
import { IDEMPOTENCY_WINDOW_MS, startForced } from "./cold.ts";
import { type PoolCheck, changeWorker, openSession, poolCheck, takeCheck } from "./fleet.ts";
import { closeInput, inputValue, readInput, respondInput } from "./inputs.ts";
import { cancel, executionKey, rerun } from "./lifecycle.ts";
import { saveManifest } from "./manifests.ts";
import {
  type Gate,
  type PoolError,
  type SaveWarning,
  checksNeeded,
  checksPassed,
  copyPool,
  createPool,
  unchecked,
  getPools,
  parsePool,
  parsePoolPatch,
  parsePools,
  poolVersions,
  replacePools,
  restartPool,
  restorePool,
  setPoolEnabled,
  updatePool,
  validPoolName,
} from "./pools.ts";
import { deleteSecret, setSecrets, validSecretName, validSecretValue } from "./secrets.ts";
import type { State } from "./state.ts";
import { QUEUE_GROUP } from "./state.ts";
import { createToken, grants, parseScopes, revokeToken } from "./tokens.ts";
import { createRun, parseCache, parseConcurrency, parseDefer, parseStreams, parseTags } from "./steps.ts";
import type { Params } from "./steps.ts";
import type { Json } from "./topics.ts";
import { type Stored, formatValue } from "./values.ts";
import { normaliseRetries } from "./worker.ts";
import {
  archiveWorkspace,
  createWorkspace,
  liveWorkspace,
  liveWorkspaceId as workspaceId,
  pauseWorkspace,
  resumeWorkspace,
  updateWorkspace,
  workspaceName,
} from "./workspaces.ts";

export interface HttpRequest {
  method: string;
  path: string;
  query: Record<string, string>;
  headers: Record<string, string | undefined>;
  body: string;
}

export interface HttpResponse {
  status: number;
  body?: string;
  headers?: Record<string, string>;
}

export const json = (status: number, value: unknown): HttpResponse => ({
  status,
  body: JSON.stringify(value),
  headers: { "content-type": "application/json" },
});

export const failure = (status: number, error: string, details?: unknown) =>
  json(status, details === undefined ? { error } : { error, details });

type Body = Record<string, Json>;

const MAX_ASSET_ENTRIES = 1000;
const MAX_ASSET_PATH_LENGTH = 1000;
const MAX_ASSET_NAME_LENGTH = 200;
const BLOB_KEY = /^[0-9a-f]{64}$/;

const badRequest = (details: unknown) => failure(400, "bad_request", details);

// The manifests have been checked, as every body is, against `FIELDS`.
function registerManifests(state: State, body: Body): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  let changed = false;
  for (const [module, targets] of Object.entries(body["manifests"] as Body)) {
    if (saveManifest(state, workspace, module, JSON.stringify(targets))) changed = true;
  }
  if (changed) touchManifests(state, body["workspaceId"] as string);
  return { status: 204 };
}

// The modules and workflow topics are rebuilt with the queue's, and this is rare.
function touchManifests(state: State, workspace: string): void {
  state.topics.touch(`workspaces/${workspace}/manifests`);
  state.topics.touchGroup(QUEUE_GROUP, "");
}

function archiveModule(state: State, body: Body): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  if (saveManifest(state, workspace, body["moduleName"] as string, null)) {
    touchManifests(state, body["workspaceId"] as string);
  }
  return { status: 204 };
}

function createSession(state: State, body: Body): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  const { token } = openSession(
    state,
    workspace,
    parseTags(body["provides"]),
    parseTags(body["accepts"]),
    state.actor,
  );
  return json(200, { sessionId: token });
}

// Draining a worker as though it had gone idle, or putting it back.
// A pool, if one's named, has to be the worker's.
function changeWorkerState(state: State, body: Body, value: "active" | "draining"): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined || typeof body["workerId"] !== "string") {
    return failure(404, "not_found");
  }
  const pool = typeof body["poolName"] === "string" ? body["poolName"] : undefined;
  const result = changeWorker(state, workspace, body["workerId"], value, pool);
  if (result === "not_found") return failure(404, "not_found");
  if (result === "stopping") {
    return failure(409, "stopping", { message: "The worker has already been asked to stop" });
  }
  if (result === "retired") {
    return failure(409, "retired", { message: "The worker was launched from the pool as it no longer is" });
  }
  return { status: 204 };
}

// A JSON dict is told apart from the values the adapter encodes, as it is on the
// way in from a worker.
function encodeJson(value: Json): Json {
  if (Array.isArray(value)) return value.map(encodeJson);
  if (typeof value !== "object" || value === null) return value;
  return {
    type: "dict",
    items: Object.entries(value).flatMap(([key, item]) => [key, encodeJson(item)]),
  };
}

function parseArgument(state: State, argument: Json): Stored | string {
  if (!Array.isArray(argument)) return "invalid";
  const [kind, value] = argument;
  if (kind === "asset") {
    if (typeof value !== "string" || value.length > 100) return "invalid";
    return formatValue(["raw", { type: "ref", index: 0 }, [["asset", value]]], state);
  }
  if (kind !== "json") return "invalid";
  try {
    const data = encodeJson(JSON.parse(value as string) as Json);
    return { type: "raw", data, references: [] };
  } catch {
    return "not_json";
  }
}

function submitWorkflow(state: State, body: Body): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  const module = body["module"] as string;
  const target = body["target"] as string;
  const now = state.now();

  const args: Stored[] = [];
  const invalid: { [index: string]: string } = {};
  for (const [index, argument] of (body["arguments"] as Json[]).entries()) {
    const parsed = parseArgument(state, argument);
    if (typeof parsed === "string") invalid[index] = parsed;
    else args.push(parsed);
  }
  if (Object.keys(invalid).length > 0) return badRequest({ arguments: invalid });
  const assets = args.flatMap((a) => a["references"] as Stored[]);
  if (assets.some((reference) => !assetExists(state, reference["assetId"] as string))) {
    return failure(404, "not_found", { arguments: "asset_unknown" });
  }
  const catalog = catalogOption(state, workspace, body["catalog"]);
  if ("error" in catalog) return badRequest({ catalog: catalog.error });

  const client = body["idempotencyKey"] as string | undefined;
  const idempotencyKey = client ? sha256(`${body["workspaceId"]}\0${client}`) : null;
  if (idempotencyKey) {
    const existing = state.sql.get<{ external_id: string; created_at: number }>(
      `SELECT external_id, created_at FROM runs WHERE idempotency_key = ?
       ORDER BY created_at DESC LIMIT 1`,
      idempotencyKey,
    );
    if (existing && existing.created_at > now - IDEMPOTENCY_WINDOW_MS) {
      return json(200, {
        runId: existing.external_id,
        stepId: `${existing.external_id}:1`,
        executionId: `${existing.external_id}:1:1`,
      });
    }
  }

  const run = createRun(
    state,
    {
      module,
      target,
      type: "workflow",
      arguments: args,
      waitFor: (body["waitFor"] as number[] | null | undefined) ?? null,
      cache: parseCache(body["cache"]),
      defer: parseDefer(body["defer"]),
      memo: (body["memo"] as Params | null | undefined) ?? null,
      delayMs: (body["delayMs"] as number | null | undefined) ?? 0,
      retries: normaliseRetries(body["retries"]),
      recurrent: body["recurrent"] === true,
      requires: parseTags(body["requires"]),
      timeoutMs: (body["timeoutMs"] as number | null | undefined) ?? 0,
      streams: parseStreams(body["streams"]),
      concurrency: parseConcurrency(body["concurrency"]),
    },
    workspace,
    { idempotencyKey, catalog: catalog.sequence },
  );
  return json(200, { runId: run, stepId: `${run}:1`, executionId: `${run}:1:1` });
}

// Relative, and staying inside whatever directory it's restored to.
function validAssetPath(path: Json | undefined): path is string {
  return (
    typeof path === "string" &&
    path !== "" &&
    path.length <= MAX_ASSET_PATH_LENGTH &&
    !path.includes("\\") &&
    !path.includes("\0") &&
    !path.split("/").some((part) => part === "" || part === "." || part === "..")
  );
}

function parseAssetEntries(
  value: Json | undefined,
): { entries: AssetEntries } | { error: Json } {
  if (!Array.isArray(value) || value.length === 0 || value.length > MAX_ASSET_ENTRIES) {
    return { error: "invalid" };
  }
  // A path can be anything, `__proto__` included, so they're collected in a map.
  const entries = new Map<string, AssetEntries[string]>();
  for (const [index, entry] of value.entries()) {
    const { path, blobKey, size, metadata } = (entry ?? {}) as Stored;
    const valid =
      validAssetPath(path) &&
      typeof blobKey === "string" &&
      BLOB_KEY.test(blobKey) &&
      Number.isInteger(size) &&
      (size as number) >= 0 &&
      (metadata == null || (typeof metadata === "object" && !Array.isArray(metadata)));
    if (!valid) return { error: { [index]: "invalid" } };
    if (entries.has(path)) return { error: "duplicate_path" };
    entries.set(path, [blobKey, size as number, metadata ?? {}]);
  }
  return { entries: Object.fromEntries(entries) };
}

function createAsset(state: State, body: Body): HttpResponse {
  const parsed = parseAssetEntries(body["entries"]);
  if ("error" in parsed) return badRequest({ entries: parsed.error });
  const name = body["name"] ?? null;
  if (name !== null && (typeof name !== "string" || name.length > MAX_ASSET_NAME_LENGTH)) {
    return badRequest({ name: "invalid" });
  }
  if (workspaceId(state, body["workspaceId"]) === undefined) return failure(404, "not_found");
  const { id, summary } = putAsset(state, name, parsed.entries);
  return json(200, {
    assetId: id,
    name: summary.name,
    totalCount: summary.totalCount,
    totalSize: summary.totalSize,
  });
}

function rerunStep(state: State, body: Body): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  const catalog = catalogOption(state, workspace, body["catalog"]);
  if ("error" in catalog) return badRequest({ catalog: catalog.error });
  const stepId = body["stepId"] as string;
  if (!/^[^:]+:[1-9][0-9]*$/.test(stepId)) return badRequest({ stepId: "invalid" });
  const result = rerun(state, stepId, workspace);
  if (result === "not_found") return failure(404, "not_found");
  if (result === "workspace_invalid") return badRequest({ workspaceId: "invalid" });
  // A snapshot chosen for this attempt alone. It's in place before it can be
  // assigned, which happens once this operation is done.
  if (catalog.sequence !== null || state.actor) {
    const key = executionKey(state, result.executionId)!;
    state.sql.run(
      `UPDATE executions SET catalog_sequence = COALESCE(?, catalog_sequence), created_by = ?
       WHERE run_id = ? AND step = ? AND attempt = ?`,
      catalog.sequence,
      state.actor && JSON.stringify(state.actor),
      key.runId,
      key.step,
      key.attempt,
    );
  }
  return json(200, result);
}

function getCatalog(state: State, body: Body): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  const prefix = body["prefix"];
  if (prefix != null && typeof prefix !== "string") return badRequest({ prefix: "invalid" });
  return json(200, { entries: heads(state, state.chain(workspace), prefix ?? null) });
}

function getCatalogVersions(state: State, body: Body): HttpResponse {
  const { limit, before } = body;
  const integer = (value: Json | undefined) => value == null || Number.isInteger(value);
  if (!integer(limit)) return badRequest({ limit: "invalid" });
  if (!integer(before)) return badRequest({ before: "invalid" });
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  if (!validPath(body["path"])) return badRequest({ path: "invalid" });
  const count = Math.min((limit as number | null | undefined) || 50, 500);
  return json(200, {
    versions: versions(
      state,
      body["path"],
      state.chain(workspace),
      count,
      (before as number | null | undefined) ?? null,
    ),
  });
}

// A value given from outside a run, the way a submitted argument is: a JSON
// document, or an existing asset.
function publishToCatalog(state: State, body: Body): HttpResponse {
  const argument = parseArgument(state, body["argument"] ?? null);
  if (typeof argument === "string") return badRequest({ argument });
  const workspace = workspaceId(state, body["workspaceId"]);
  if (workspace === undefined) return failure(404, "not_found");
  const path = body["path"];
  if (!validPath(path)) return badRequest({ path: "invalid" });
  if (missingAsset(argument)) return failure(404, "not_found", { argument: "asset_unknown" });
  const { version, created } = publishCatalog(state, path, workspace, argument, null);
  return json(200, { version, created });
}

// An execution can be cancelled from a workspace that sees it, which is its own or
// one that inherits from it, and by a grant that covers its own.
function cancelExecution(state: State, body: Body, access: Access): HttpResponse {
  const workspace = workspaceId(state, body["workspaceId"]);
  const id = body["executionId"] as string;
  const key = workspace === undefined ? undefined : executionKey(state, id);
  const owner =
    key &&
    state.sql.get<{ workspace_id: number }>(
      "SELECT workspace_id FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
      key.runId,
      key.step,
      key.attempt,
    )?.workspace_id;
  if (owner === undefined || !state.chain(workspace!).includes(owner)) {
    return failure(404, "not_found");
  }
  if (!coversAny(access.workspaces, workspaceName(state, owner)!)) return failure(403, "forbidden");
  cancel(state, id, workspace);
  return json(200, {});
}

function inputIdOf(body: Body): string | null {
  const id = body["inputId"];
  return typeof id === "string" ? id : null;
}

function getInput(state: State, body: Body): HttpResponse {
  const id = inputIdOf(body);
  if (id === null) return badRequest({ input_id: "required" });
  const value = inputValue(state, id, false);
  return value === undefined ? failure(404, "not_found") : json(200, value);
}

function answerInput(state: State, body: Body): HttpResponse {
  const id = inputIdOf(body);
  if (id === null) return badRequest({ input_id: "required" });
  const result = respondInput(state, id, body["value"] ?? null);
  if (result === "not_found") return failure(404, "not_found");
  if (result === "already_responded") return failure(409, "already_responded");
  if (typeof result === "object") return failure(422, "validation_failed", result.invalid);
  return json(200, {});
}

function dismissInput(state: State, body: Body): HttpResponse {
  const id = inputIdOf(body);
  if (id === null) return badRequest({ input_id: "required" });
  const result = closeInput(state, id, "dismissed");
  if (result === "not_found") return failure(404, "not_found");
  if (result === "already_responded") return failure(409, "already_responded");
  return json(200, {});
}

// Changes a workspace named by the body, which has to be one that's still live.
function withWorkspace(
  state: State,
  body: Body,
  change: (id: number) => HttpResponse,
): HttpResponse {
  const id = workspaceId(state, body["workspaceId"]);
  return id === undefined ? failure(404, "not_found") : change(id);
}

const poolFailure = (e: PoolError) =>
  "invalid" in e ? badRequest(flatten("pool", e.invalid)) : failure(e.status, e.error, e.details);

// A request's errors by field, with nested ones as dotted paths, so that a bad
// region in a pool's launcher is `pool.launcher.region`.
function flatten(prefix: string, error: Json, out: { [field: string]: Json } = {}) {
  if (typeof error === "object" && error !== null && !Array.isArray(error)) {
    for (const [key, value] of Object.entries(error)) flatten(`${prefix}.${key}`, value, out);
  } else {
    out[prefix] = error;
  }
  return out;
}

// A live workspace the caller's grant covers, as its id and name.
function workspaceFor(
  state: State,
  body: Body,
): { id: number; name: string } | undefined {
  return liveWorkspace(state, body["workspaceId"]);
}

// The operations that save pools, which a launcher is asked about first (see
// "Checking before saving" in pools.ts) unless they say not to (`check`).
const POOL_SAVES = new Set([
  "create_pool",
  "update_pool",
  "update_pools",
  "enable_pool",
  "restore_pool",
]);

type CheckNeeded = Extract<PoolCheck, { key: string }>;

// The checks a request that saves pools needs made before it, for the host to
// make: found by going as far as the save would, without making it.
export function poolChecksNeeded(
  state: State,
  name: string,
  body: Body,
  ifMatch: string | null,
): CheckNeeded[] {
  if (!POOL_SAVES.has(name) || body["check"] === false) return [];
  const [required, optional] = FIELDS[name]!;
  if (checkFields(body, required, optional)) return [];
  const needs: CheckNeeded[] = [];
  poolOperation(state, name, body, ifMatch, checksNeeded(state, needs));
  return needs;
}

function poolOperation(
  state: State,
  name: string,
  body: Body,
  ifMatch: string | null,
  // In place of the checks the host has made, for finding which it needs to.
  finding?: Gate,
) {
  const workspace = workspaceFor(state, body);
  const warnings: SaveWarning[] = [];
  const gate = body["check"] === false ? unchecked : (finding ?? checksPassed(state, warnings));
  // Saved, with anything worth saying of what was.
  const saved = () => (warnings.length > 0 ? json(200, { warnings }) : { status: 204 });
  if (name === "get_pools") {
    if (!workspace) return failure(404, "not_found");
    const { pools, hash } = getPools(state, workspace.id);
    const reply = json(200, pools);
    return { ...reply, headers: { ...reply.headers, etag: `"${hash}"` } };
  }
  if (name === "update_pools") {
    const pools = parsePools(state, body["pools"]);
    if ("error" in pools) return badRequest(flatten("pools", pools.error));
    if (!workspace) return failure(404, "not_found");
    const error = replacePools(state, workspace, pools.ok, ifMatch, gate);
    return error ? poolFailure(error) : saved();
  }
  if (!validPoolName(body["poolName"])) return badRequest({ poolName: "invalid" });
  const poolName = body["poolName"];
  switch (name) {
    case "create_pool": {
      // From another pool, where it says so (`from`, its name and perhaps
      // one of its versions), with the pool it gives as changes to that.
      const from = body["from"] as Body | null | undefined;
      if (from != null) {
        const version = from["version"] ?? null;
        const valid =
          typeof from === "object" &&
          validPoolName(from["poolName"]) &&
          (version === null || Number.isInteger(version));
        if (!valid) return badRequest({ from: "invalid" });
        const patch = parsePoolPatch(state, body["pool"] ?? {});
        if ("error" in patch) return badRequest(flatten("pool", patch.error));
        if (!workspace) return failure(404, "not_found");
        const source = { name: from["poolName"] as string, version: version as number | null };
        const error = copyPool(state, workspace, poolName, source, patch.ok ?? {}, gate);
        return error ? poolFailure(error) : saved();
      }
      const pool = parsePool(state, body["pool"]);
      if ("error" in pool) return badRequest(flatten("pool", pool.error));
      if (!workspace) return failure(404, "not_found");
      const error = createPool(state, workspace, poolName, pool.ok, gate);
      return error ? poolFailure(error) : saved();
    }
    // Answered from the check the host made before the request (see
    // `prefetch`), or without one for a pool that couldn't get that far.
    case "check_pool": {
      if (!workspace) return failure(404, "not_found");
      const check = poolCheck(state, workspace.id, poolName);
      if (!check) return failure(404, "not_found");
      const result = "result" in check ? check.result : takeCheck(state, check.key);
      if (!result) {
        return failure(503, "unavailable", { message: "The pool's launcher couldn't be asked" });
      }
      return json(200, {
        ok: result.ok,
        error: result.ok ? null : result.error,
        detail: result.detail ?? null,
        warnings: check.warnings,
      });
    }
    case "update_pool": {
      if (!("pool" in body)) return badRequest({ pool: "required" });
      const patch = parsePoolPatch(state, body["pool"]);
      if ("error" in patch) return badRequest(flatten("pool", patch.error));
      if (!workspace) return failure(404, "not_found");
      const error = updatePool(state, workspace, poolName, patch.ok, gate);
      return error ? poolFailure(error) : saved();
    }
    case "restart_pool": {
      if (!workspace) return failure(404, "not_found");
      return restartPool(state, workspace.id, poolName) ? { status: 204 } : failure(404, "not_found");
    }
    case "get_pool_versions": {
      if (!workspace) return failure(404, "not_found");
      const limit = Math.min(Math.max((body["limit"] as number | undefined) || 50, 1), 500);
      const before = (body["before"] as number | undefined) ?? null;
      const versions = poolVersions(state, workspace.id, poolName, limit, before);
      return versions ? json(200, { versions }) : failure(404, "not_found");
    }
    case "restore_pool": {
      if (!workspace) return failure(404, "not_found");
      const result = restorePool(state, workspace, poolName, body["version"] as number, gate);
      if (!("changed" in result)) return poolFailure(result);
      return json(200, { ...result, ...(warnings.length > 0 ? { warnings } : {}) });
    }
    default: {
      if (!workspace) return failure(404, "not_found");
      const error = setPoolEnabled(state, workspace, poolName, name === "enable_pool", gate);
      return error ? poolFailure(error) : saved();
    }
  }
}

function adminOperation(state: State, name: string, body: Body, access: Access): HttpResponse {
  switch (name) {
    case "create_token": {
      if (!state.config.secret) {
        return failure(501, "not_configured", {
          message: "Service tokens require COFLUX_SECRET to be configured",
        });
      }
      const tokenName = body["name"] ?? null;
      if (tokenName !== null && typeof tokenName !== "string") {
        return badRequest({ name: "invalid" });
      }
      const requested = body["workspaces"] == null ? null : parseScopes(body["workspaces"]);
      if (body["workspaces"] != null && requested === null) {
        return badRequest({ workspaces: "invalid" });
      }
      if (requested && !grants(access, requested)) {
        return failure(403, "forbidden", {
          message: "Cannot create token with broader access than your own",
        });
      }
      return json(200, createToken(state, access, tokenName, requested));
    }
    case "revoke_token": {
      const externalId = body["externalId"];
      if (typeof externalId !== "string") return badRequest({ external_id: "required" });
      const result = revokeToken(state, access, externalId);
      if (result === "not_found") return failure(404, "not_found");
      if (result === "forbidden") return failure(403, "forbidden");
      return { status: 204 };
    }
    // Values by name, all for the same workspaces.
    case "set_secrets": {
      const errors: { [field: string]: Json } = {};
      const scopes = parseScopes(body["workspaces"]);
      if (!scopes) errors["workspaces"] = body["workspaces"] == null ? "required" : "invalid";
      const values = body["values"];
      if (values == null) {
        errors["values"] = "required";
      } else if (typeof values !== "object" || Array.isArray(values)) {
        errors["values"] = "invalid";
      } else if (Object.keys(values).length === 0) {
        errors["values"] = "required";
      } else {
        const bad = Object.keys(values).find(
          (name) => !validSecretName(name) || !validSecretValue(values[name]),
        );
        if (bad !== undefined) {
          errors[`values.${bad}`] = validSecretName(bad) ? "invalid" : "malformed";
        }
      }
      if (Object.keys(errors).length > 0) return badRequest(errors);
      const result = setSecrets(state, access, scopes!, values as { [name: string]: string });
      if (result === "forbidden") return failure(403, "forbidden");
      if (result === "no_secret") {
        return badRequest({ message: "Secrets require COFLUX_SECRET to be configured" });
      }
      return json(200, { secrets: result });
    }
    case "delete_secret": {
      const scopes = parseScopes(body["workspaces"]);
      if (!validSecretName(body["name"])) return badRequest({ name: "invalid" });
      if (!scopes) return badRequest({ workspaces: "invalid" });
      const result = deleteSecret(state, access, scopes, body["name"] as string);
      if (result === "forbidden") return failure(403, "forbidden");
      if (result === "not_found") return failure(404, "not_found");
      return json(200, { workspaces: result });
    }
    // Epochs are gone. Rotating one now puts every settled run in cold
    // storage, however new, which is the nearest thing: the first batch now,
    // and the rest by the timer. Logs aren't rotated.
    default:
      if (access.type !== "super") return failure(403, "forbidden");
      if (name === "rotate_epoch") startForced(state);
      return { status: 204 };
  }
}

const ADMIN = new Set([
  "create_token",
  "revoke_token",
  "set_secrets",
  "delete_secret",
  "rotate_epoch",
  "rotate_logs",
]);
const POOLS = new Set([
  "create_pool",
  "update_pool",
  "update_pools",
  "get_pools",
  "enable_pool",
  "disable_pool",
  "restart_pool",
  "check_pool",
  "get_pool_versions",
  "restore_pool",
]);
const INPUTS = new Set(["get_input", "respond_input", "dismiss_input"]);

const WORKSPACE = { workspaceId: string() };
const WORKER = { ...WORKSPACE, workerId: string() };
const WORKER_OPTIONAL = { poolName: string() };

// What each operation has to be sent, and may be, as far as their shapes go.
// What's only checked against what's there, like names and paths, is left to the
// operation.
const FIELDS: { [operation: string]: [{ [field: string]: Check }, { [field: string]: Check }?] } = {
  create_workspace: [{}, { baseId: string() }],
  update_workspace: [WORKSPACE, { baseId: string() }],
  pause_workspace: [WORKSPACE],
  resume_workspace: [WORKSPACE],
  archive_workspace: [WORKSPACE],
  register_manifests: [{ ...WORKSPACE, manifests }],
  archive_module: [{ ...WORKSPACE, moduleName: string() }],
  create_asset: [WORKSPACE],
  create_session: [WORKSPACE, { provides: tags, accepts: tags }],
  drain_worker: [WORKER, WORKER_OPTIONAL],
  undrain_worker: [WORKER, WORKER_OPTIONAL],
  stop_worker: [WORKER, WORKER_OPTIONAL],
  resume_worker: [WORKER, WORKER_OPTIONAL],
  submit_workflow: [
    { ...WORKSPACE, module: string(), target: string(), arguments: array },
    {
      waitFor: indexes(),
      cache,
      defer,
      delayMs: integer,
      retries,
      recurrent: boolean,
      timeoutMs: integer,
      requires: tags,
      memo: indexes(true),
      streams,
      concurrency,
      idempotencyKey: string(),
      catalog: string(),
    },
  ],
  rerun_step: [{ ...WORKSPACE, stepId: string() }, { catalog: string() }],
  get_catalog: [WORKSPACE],
  get_catalog_versions: [WORKSPACE],
  publish_catalog: [WORKSPACE],
  cancel_execution: [{ ...WORKSPACE, executionId: string() }],
  ...Object.fromEntries([...POOLS].map((name) => [name, [WORKSPACE]])),
  ...Object.fromEntries([...POOL_SAVES].map((name) => [name, [WORKSPACE, { check: boolean }]])),
  get_pool_versions: [WORKSPACE, { limit: integer, before: integer }],
  restore_pool: [{ ...WORKSPACE, version: integer }, { check: boolean }],
};

// Why new work can't be asked for from outside, if it can't: the project's on
// hold, or as much is waiting as it may have. A running execution's own steps
// are taken while it's on hold, so that what's begun isn't broken off.
function refusal(state: State): HttpResponse | null {
  if (state.hold) return failure(403, "held", { reason: state.hold.reason });
  const past = queueFull(state);
  return past && failure(429, "limit_exceeded", past);
}

// Everything that names a workspace, by id or by an input of it, needs a grant
// that covers it.
export function operation(
  state: State,
  name: string,
  body: Body,
  access: Access,
  ifMatch: string | null = null,
): HttpResponse {
  if (ADMIN.has(name)) return adminOperation(state, name, body, access);
  const [required, optional] = FIELDS[name] ?? [{}];
  const errors = checkFields(body, required, optional);
  if (errors) {
    const flat = {};
    for (const [field, error] of Object.entries(errors)) flatten(field, error, flat);
    return badRequest(flat);
  }
  const covered = (workspaceName: string) => coversAny(access.workspaces, workspaceName);
  if (name !== "update_workspace" && "workspaceId" in body) {
    const workspace = workspaceFor(state, body);
    if (workspace && !covered(workspace.name)) return failure(403, "forbidden");
  }
  if (INPUTS.has(name)) {
    const input = readInput(state, inputIdOf(body) ?? "");
    const workspace = input && workspaceName(state, input.workspaceId);
    if (workspace && !covered(workspace)) return failure(403, "forbidden");
  }
  if (POOLS.has(name)) return poolOperation(state, name, body, ifMatch);
  switch (name) {
    case "create_workspace": {
      if (typeof body["name"] === "string" && !covered(body["name"])) {
        return badRequest({ name: "restricted" });
      }
      const created = createWorkspace(state, body["name"], body["baseId"]);
      return "errors" in created ? badRequest(created.errors) : json(200, created);
    }
    case "update_workspace":
      return withWorkspace(state, body, (id) => {
        const current = workspaceFor(state, body)!.name;
        const renamed = typeof body["name"] === "string" ? body["name"] : current;
        if (!covered(current) || !covered(renamed)) return badRequest({ name: "restricted" });
        const errors = updateWorkspace(state, id, body["name"], body["baseId"]);
        return errors ? badRequest(errors) : { status: 204 };
      });
    case "pause_workspace":
      return withWorkspace(state, body, (id) => {
        pauseWorkspace(state, id);
        return { status: 204 };
      });
    case "resume_workspace":
      return withWorkspace(state, body, (id) => {
        resumeWorkspace(state, id);
        return { status: 204 };
      });
    case "archive_workspace":
      return withWorkspace(state, body, (id) =>
        archiveWorkspace(state, id)
          ? { status: 204 }
          : badRequest({ workspaceId: "has_dependencies" }),
      );
    case "register_manifests":
      return registerManifests(state, body);
    case "archive_module":
      return archiveModule(state, body);
    case "create_asset":
      return createAsset(state, body);
    case "create_session":
      return createSession(state, body);
    // Also by the names they had before, which Studio still uses with older
    // engines.
    case "drain_worker":
    case "stop_worker":
      return changeWorkerState(state, body, "draining");
    case "undrain_worker":
    case "resume_worker":
      return changeWorkerState(state, body, "active");
    case "submit_workflow":
      return refusal(state) ?? submitWorkflow(state, body);
    case "rerun_step":
      return refusal(state) ?? rerunStep(state, body);
    case "get_catalog":
      return getCatalog(state, body);
    case "get_catalog_versions":
      return getCatalogVersions(state, body);
    case "publish_catalog":
      return publishToCatalog(state, body);
    case "cancel_execution":
      return cancelExecution(state, body, access);
    case "get_input":
      return getInput(state, body);
    case "respond_input":
      return answerInput(state, body);
    case "dismiss_input":
      return dismissInput(state, body);
    default:
      return failure(404, "not_found");
  }
}
