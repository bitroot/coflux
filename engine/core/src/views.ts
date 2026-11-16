// What topics publish, built from the database.

import { getAsset } from "./assets.ts";
import { coversAny } from "./auth.ts";
import { catalogGate, catalogTopic, isCatalogWait } from "./catalog.ts";
import { archivedOutcome } from "./cold.ts";
import { sessionWorker } from "./fleet.ts";
import { inputValue, isInputId, readInput, workspaceInputs } from "./inputs.ts";
import { finalResult } from "./lifecycle.ts";
import { gatesFor } from "./limits.ts";
import { executionSource, groupSource, runSource, stepsSource } from "./runtopics.ts";
import { poolTopic, poolsTopic } from "./pools.ts";
import { secretsTopic } from "./secrets.ts";
import type { RunOptions, State, StepOptions } from "./state.ts";
import { QUEUE_GROUP } from "./state.ts";
import { parseCache, parseConcurrency } from "./steps.ts";
import { isStreamWait, streamTopic, streamWorkspace, waitGate } from "./streams.ts";
import { tokensTopic } from "./tokens.ts";
import type { Json, TopicSource } from "./topics.ts";
import { executionsTopic } from "./usage.ts";
import type { Stored } from "./values.ts";
import { normaliseRetries } from "./worker.ts";
import { runWorkspace } from "./workspaces.ts";

// Whether a grant reaches a workspace, by its external id. One that doesn't exist
// is left for the topic to say so.
function reaches(state: State, scopes: string[], workspaceId: number | string | undefined) {
  if (scopes.includes("*") || workspaceId === undefined) return true;
  const column = typeof workspaceId === "number" ? "id" : "external_id";
  const row = state.sql.get<{ name: string }>(
    `SELECT name FROM workspaces WHERE ${column} = ?`,
    workspaceId,
  );
  return !row || coversAny(scopes, row.name);
}

export function route(
  state: State,
  path: string,
  scopes: string[],
): TopicSource | null | "forbidden" {
  if (path === "workspaces") {
    return {
      root: [],
      scoped: true,
      full: () => workspacesValue(state, scopes),
      part: (key) => workspacesValue(state, scopes)[key],
    };
  }
  if (path === "tokens") return { ...tokensTopic(state, scopes), scoped: true };
  if (path === "secrets") return { ...secretsTopic(state, scopes), scoped: true };
  const named = /^workspaces\/([^/]+)\//.exec(path)?.[1];
  if (!reaches(state, scopes, named)) return "forbidden";
  const asset = /^asset\/([^/]+)$/.exec(path);
  if (asset) {
    return { root: [], full: () => assetValue(state, asset[1]!), part: () => undefined };
  }
  const manifests = /^workspaces\/([^/]+)\/manifests$/.exec(path);
  if (manifests) {
    return { root: [], full: () => manifestsValue(state, manifests[1]!), part: () => undefined };
  }
  const workflow = /^workspaces\/([^/]+)\/workflows\/(.+)\/([^/]+)$/.exec(path);
  if (workflow) {
    const [, workspace, module, target] = workflow as unknown as string[];
    if (!workflowKnown(state, workspace!, module!, target!)) return null;
    return {
      root: [],
      group: QUEUE_GROUP,
      full: () => workflowValue(state, workspace!, module!, target!),
    };
  }
  const stream = /^streams\/(([^/:]+):(\d+)_(\d+))$/.exec(path);
  if (stream) {
    if (!reaches(state, scopes, streamWorkspace(state, stream[1]!))) return "forbidden";
    return { root: [], full: () => streamTopic(state, stream[1]!), part: () => undefined };
  }
  const input = /^inputs\/([^/]+\/i\d+)$/.exec(path);
  if (input) {
    if (!reaches(state, scopes, readInput(state, input[1]!)?.workspaceId)) return "forbidden";
    return { root: [], full: () => inputValue(state, input[1]!, true), part: () => undefined };
  }
  const executions = /^workspaces\/([^/]+)\/executions$/.exec(path);
  if (executions) return executionsTopic(state, executions[1]!);
  const sessions = /^workspaces\/([^/]+)\/sessions$/.exec(path);
  if (sessions) return { root: [], full: () => sessionsValue(state, sessions[1]!) };
  const modules = /^workspaces\/([^/]+)\/modules$/.exec(path);
  if (modules) {
    return { root: [], group: QUEUE_GROUP, full: () => modulesValue(state, modules[1]!) };
  }
  const pools = /^workspaces\/([^/]+)\/pools$/.exec(path);
  if (pools) return poolsTopic(state, pools[1]!);
  const pool = /^workspaces\/([^/]+)\/pools\/([^/]+)$/.exec(path);
  if (pool) return poolTopic(state, pool[1]!, pool[2]!);
  const inputs = /^workspaces\/([^/]+)\/inputs$/.exec(path);
  if (inputs) {
    return { root: [], full: () => workspaceInputs(state, inputs[1]!), part: () => undefined };
  }
  const catalog = /^workspaces\/([^/]+)\/catalog$/.exec(path);
  if (catalog) return catalogTopic(state, catalog[1]!);
  const queue = /^workspaces\/([^/]+)\/queue$/.exec(path);
  if (queue) {
    return {
      root: [],
      group: QUEUE_GROUP,
      full: () => queueValue(state, queue[1]!),
    };
  }
  const runs = /^workspaces\/([^/]+)\/runs\/([^/]+)(?:\/(steps)|\/executions\/([^/]+)(?:\/groups\/([^/]+))?)?$/.exec(path);
  if (!runs) return null;
  const [, workspace, run, steps, execution, group] = runs as unknown as (string | undefined)[];
  const visible = runVisible(state, scopes, workspace!, run!);
  if (visible !== true) return visible;
  if (steps) return stepsSource(state, workspace!, run!);
  if (group !== undefined) return groupSource(state, workspace!, run!, execution!, group);
  if (execution !== undefined) return executionSource(state, workspace!, run!, execution);
  return runSource(state, workspace!, run!);
}

// A run is seen from the workspace it belongs to, or one that inherits from it,
// as a re-run in a derived workspace sees its base's run. The grant has to cover
// the run's workspace as well as the one it's seen from.
function runVisible(
  state: State,
  scopes: string[],
  workspace: string,
  run: string,
): true | null | "forbidden" {
  const from = liveWorkspace(state, workspace);
  const owner = runWorkspace(state, run);
  if (from === undefined || !owner || !state.chain(from).includes(owner.id)) return null;
  return coversAny(scopes, owner.name) ? true : "forbidden";
}

// Every unfinished execution in the workspace, and what's holding back any that
// are waiting. Follows active work, not history.
function queueValue(state: State, workspace: string): Json | undefined {
  const ws = state.sql.get<{ id: number }>(
    "SELECT id FROM workspaces WHERE external_id = ? AND state != 2",
    workspace,
  );
  if (!ws) return undefined;
  const value: { [id: string]: Json } = {};
  for (const row of state.sql.all<{
    run_id: number;
    step: number;
    attempt: number;
    execute_after: number | null;
    assigned_at: number | null;
    created_at: number;
    run: string;
    module: string;
    target: string;
    options: string;
  }>(
    `SELECT e.run_id, e.step, e.attempt, e.execute_after, e.assigned_at, e.created_at,
       r.external_id AS run, s.module, s.target, s.options
     FROM executions e
     JOIN runs r ON r.id = e.run_id
     JOIN steps s ON s.run_id = e.run_id AND s.number = e.step
     WHERE e.completed_at IS NULL AND e.workspace_id = ?`,
    ws.id,
  )) {
    const dependencies = state.sql
      .all<{ dependency: string }>(
        `SELECT dependency FROM execution_waits
         WHERE run_id = ? AND step = ? AND attempt = ? AND any_of != 2`,
        row.run_id,
        row.step,
        row.attempt,
      )
      .map(({ dependency }): Json =>
        isInputId(dependency)
          ? { type: "input", inputId: dependency }
          : isStreamWait(dependency)
            ? waitGate(state, dependency)
            : isCatalogWait(dependency)
              ? catalogGate(dependency)
              : { type: "execution", executionId: dependency },
      );
    const options = JSON.parse(row.options) as StepOptions;
    const id = `${row.run}:${row.step}:${row.attempt}`;
    // Only what's ready to run is held back by a limit.
    const ready =
      dependencies.length === 0 &&
      row.assigned_at === null &&
      (row.execute_after === null || row.execute_after <= state.now());
    if (ready) dependencies.push(...gatesFor(state, id, { workspaceId: ws.id, options }));
    value[id] = {
      module: row.module,
      target: row.target,
      runId: row.run,
      stepId: `${row.run}:${row.step}`,
      stepNumber: row.step,
      attempt: row.attempt,
      executeAfter: row.execute_after,
      createdAt: row.created_at,
      assignedAt: row.assigned_at,
      dependencies,
      requires: options.effectiveRequires ?? {},
    };
  }
  return value;
}

function assetValue(state: State, id: string): Json | undefined {
  const asset = getAsset(state, id);
  if (!asset) return undefined;
  // Built from entries, since a path can be `__proto__`.
  const entries = Object.fromEntries(
    Object.entries(asset.entries).map(([path, [blobKey, size, metadata]]) => [
      path,
      { blobKey, size, metadata },
    ]),
  );
  return { name: asset.name, entries };
}

function manifestsValue(state: State, workspace: string): Json | undefined {
  const known = state.sql.get(
    "SELECT 1 AS found FROM workspaces WHERE external_id = ? AND state != 2",
    workspace,
  );
  if (!known) return undefined;
  const value: { [module: string]: Json } = {};
  for (const { module, targets } of state.sql.all<{ module: string; targets: string }>(
    `SELECT m.module, m.targets FROM manifests m
     JOIN workspaces w ON w.id = m.workspace_id
     WHERE w.external_id = ?`,
    workspace,
  )) {
    const workflows: { [name: string]: Json } = {};
    for (const [name, definition] of Object.entries(JSON.parse(targets) as Stored)) {
      const d = definition as Stored;
      workflows[name] = {
        parameters: ((d["parameters"] ?? []) as Stored[]).map((p) => ({
          name: p["name"]!,
          default: p["default"] ?? null,
          annotation: p["annotation"] ?? null,
        })),
        waitFor: d["waitFor"] ?? [],
        cache: parseCache(d["cache"]) as unknown as Json,
        defer: d["defer"] ?? null,
        delayMs: d["delayMs"] ?? 0,
        retries: normaliseRetries(d["retries"]) as unknown as Json,
        requires: d["requires"] ?? {},
        concurrency: (parseConcurrency(d["concurrency"]) as unknown as Json) ?? null,
      };
    }
    value[module] = workflows;
  }
  return value;
}

// Archived workspaces are listed too, as Studio names the workspace an old run
// or catalog version came from. They're shown by the name they had: archiving
// suffixes it (see `archiveWorkspace`), and `#` can't be in a name otherwise.
function workspacesValue(state: State, scopes: string[]): { [key: string]: Json } {
  const value: { [key: string]: Json } = {};
  const STATES = ["active", "paused", "archived"];
  for (const row of state.sql.all<{
    external_id: string;
    name: string;
    base: string | null;
    state: number;
  }>(
    `SELECT w.external_id, w.name, b.external_id AS base, w.state
     FROM workspaces w LEFT JOIN workspaces b ON b.id = w.base_id`,
  )) {
    const name = row.name.split("#")[0]!;
    if (!coversAny(scopes, name)) continue;
    value[row.external_id] = {
      name,
      baseId: row.base,
      state: STATES[row.state]!,
    };
  }
  return value;
}

const liveWorkspace = (state: State, externalId: string) =>
  state.sql.get<{ id: number }>(
    "SELECT id FROM workspaces WHERE external_id = ? AND state != 2",
    externalId,
  )?.id;

// From memory, as that's where whether a session is connected and what it's
// running are known.
function sessionsValue(state: State, workspace: string): Json | undefined {
  const id = liveWorkspace(state, workspace);
  if (id === undefined) return undefined;
  const value: { [id: string]: Json } = {};
  for (const session of state.sessions.values()) {
    if (session.workspaceId !== id) continue;
    const targets: { [module: string]: string[] } = {};
    for (const key of session.targets) {
      const [, module, target] = key.split("\0") as [string, string, string];
      (targets[module] ??= []).push(target);
    }
    for (const names of Object.values(targets)) names.sort();
    const worker = sessionWorker(state, session);
    value[session.externalId] = {
      connected: session.conn !== null,
      executing: session.running.size,
      concurrency: session.concurrency,
      poolName: worker?.pool ?? null,
      targets,
      provides: session.provides,
      accepts: session.accepts,
      workerState: worker?.state ?? null,
      executions: session.executions,
    };
  }
  return value;
}

// Each run with something unfinished in the workspace, by its root target:
// running once anything of it has been assigned, and queued until then.
function activeRuns(
  state: State,
  workspaceId: number,
  target?: { module: string; target: string },
): Map<string, Map<string, "running" | "queued">> {
  const byTarget = new Map<string, Map<string, "running" | "queued">>();
  for (const row of state.sql.all<{
    run: string;
    module: string;
    target: string;
    assigned_at: number | null;
  }>(
    `SELECT r.external_id AS run, r.module, r.target, e.assigned_at
     FROM executions e JOIN runs r ON r.id = e.run_id
     WHERE e.completed_at IS NULL AND e.workspace_id = ?`,
    workspaceId,
  )) {
    if (target && (row.module !== target.module || row.target !== target.target)) continue;
    const key = `${row.module}\0${row.target}`;
    let runs = byTarget.get(key);
    if (!runs) byTarget.set(key, (runs = new Map()));
    if (row.assigned_at !== null) runs.set(row.run, "running");
    else if (!runs.has(row.run)) runs.set(row.run, "queued");
  }
  return byTarget;
}

function modulesValue(state: State, workspace: string): Json | undefined {
  const id = liveWorkspace(state, workspace);
  if (id === undefined) return undefined;
  const active = activeRuns(state, id);
  const value: { [module: string]: Json } = {};
  for (const { module, targets } of state.sql.all<{ module: string; targets: string }>(
    "SELECT module, targets FROM manifests WHERE workspace_id = ?",
    id,
  )) {
    const workflows: { [name: string]: Json } = {};
    for (const name of Object.keys(JSON.parse(targets) as Stored)) {
      workflows[name] = {
        activeRuns: Object.fromEntries(active.get(`${module}\0${name}`) ?? []),
      };
    }
    value[module] = { workflows };
  }
  return value;
}

const MAX_WORKFLOW_RUNS = 50;

const OUTCOMES: { [type: string]: string } = {
  value: "completed",
  recurred: "completed",
  stream_errored: "completed",
  stream_timeout: "completed",
  error: "errored",
  cancelled: "cancelled",
  abandoned: "aborted",
  crashed: "aborted",
  timeout: "aborted",
};

function workflowConfiguration(definition: Stored): Json {
  const streams = definition["streams"] as Stored | null | undefined;
  const defer = definition["defer"] as Stored | null | undefined;
  return {
    waitFor: definition["waitFor"] ?? [],
    cache: parseCache(definition["cache"]) as unknown as Json,
    defer: defer ? { params: defer["params"] ?? null } : null,
    delayMs: definition["delayMs"] ?? 0,
    retries: normaliseRetries(definition["retries"]) as unknown as Json,
    recurrent: definition["recurrent"] === true,
    timeoutMs: definition["timeoutMs"] ?? 0,
    requires: definition["requires"] ?? {},
    memo: definition["memo"] === true,
    streams:
      streams && ("buffer" in streams || streams["timeout_ms"] != null)
        ? { buffer: streams["buffer"] ?? null, timeoutMs: streams["timeout_ms"] ?? null }
        : null,
    concurrency: (parseConcurrency(definition["concurrency"]) as unknown as Json) ?? null,
  };
}

// Whether a workflow is registered or has run, without which it isn't found.
function workflowKnown(state: State, workspace: string, module: string, target: string): boolean {
  const id = liveWorkspace(state, workspace);
  if (id === undefined) return false;
  const row = state.sql.get<{ targets: string }>(
    "SELECT targets FROM manifests WHERE workspace_id = ? AND module = ?",
    id,
    module,
  );
  if (row && Object.hasOwn(JSON.parse(row.targets) as object, target)) return true;
  return !!state.sql.get(
    "SELECT 1 AS found FROM runs WHERE workspace_id = ? AND module = ? AND target = ? LIMIT 1",
    id,
    module,
    target,
  );
}

// The workflow as its module's manifest has it now, and its most recent runs.
// A definition that's been dropped from the manifest is gone, as a fresh look
// would find it. One that's watched as it stops being registered, having never
// run, is left empty rather than as it was.
function workflowValue(
  state: State,
  workspace: string,
  module: string,
  target: string,
): Json | undefined {
  const id = liveWorkspace(state, workspace);
  if (id === undefined) return undefined;
  const row = state.sql.get<{ targets: string }>(
    "SELECT targets FROM manifests WHERE workspace_id = ? AND module = ?",
    id,
    module,
  );
  const definition = row && (JSON.parse(row.targets) as { [name: string]: Stored })[target];
  const recent = state.sql.all<{
    external_id: string;
    options: string;
    created_at: number;
    archived: string | null;
  }>(
    `SELECT external_id, options, created_at, archived FROM runs
     WHERE workspace_id = ? AND module = ? AND target = ?
     ORDER BY created_at DESC LIMIT ?`,
    id,
    module,
    target,
    MAX_WORKFLOW_RUNS,
  );
  const active = activeRuns(state, id, { module, target }).get(`${module}\0${target}`);
  const runs: { [id: string]: Json } = {};
  for (const run of recent) {
    const options = JSON.parse(run.options) as RunOptions;
    const type =
      run.archived === null
        ? (finalResult(state, `${run.external_id}:1:1`)?.["type"] as string | undefined)
        : archivedOutcome(run.archived);
    runs[run.external_id] = {
      id: run.external_id,
      createdAt: run.created_at,
      createdBy: (options.createdBy as unknown as Json) ?? null,
      outcome: (type && OUTCOMES[type]) ?? null,
      active: active?.get(run.external_id) ?? null,
    };
  }
  return {
    parameters: definition
      ? ((definition["parameters"] ?? []) as Stored[]).map((p) => ({
          name: p["name"]!,
          default: p["default"] ?? null,
          annotation: p["annotation"] ?? null,
        }))
      : null,
    instruction: definition ? (definition["instruction"] ?? null) : null,
    configuration: definition ? workflowConfiguration(definition) : null,
    runs,
  };
}
