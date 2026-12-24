// Creating work: what a step was asked to be, the keys that decide when it can be
// reused, and the rows for a new run or a new child.

import { type Exceeded, exceeded, queueFull } from "./caps.ts";
import { sha256 } from "./hash.ts";
import { type Key, schedule } from "./lifecycle.ts";
import type {
  CacheConfig,
  Gate,
  Retries,
  RunOptions,
  State,
  StepOptions,
  StreamsConfig,
  Tags,
} from "./state.ts";
import type { Json } from "./topics.ts";
import { QUEUE_GROUP } from "./state.ts";
import { type Stored, valueKey } from "./values.ts";

export type Params = boolean | number[];

export interface StepSpec {
  module: string;
  target: string;
  type: string;
  arguments: Stored[];
  waitFor?: number[] | null | undefined;
  cache?: CacheConfig | null | undefined;
  defer?: { params: Params } | null | undefined;
  memo?: Params | null | undefined;
  delayMs?: number | null | undefined;
  retries?: Retries | null | undefined;
  recurrent?: boolean | undefined;
  requires?: Tags | undefined;
  timeoutMs?: number | undefined;
  streams?: StreamsConfig | null | undefined;
  concurrency?: Concurrency | null | undefined;
  // Limits already keyed, for a step that takes them over from another.
  concurrencyGate?: Gate | undefined;
  groupGate?: Gate | undefined;
}

export interface Concurrency {
  limit: number;
  params: Params;
  namespace: string | null;
}

// A limit on how many executions sharing a key run at once. `params` picks the
// arguments the key is built from, and the namespace defaults to the target.
export function parseConcurrency(value: Json | undefined): Concurrency | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const limit = value["limit"];
  if (typeof limit !== "number" || limit < 1) return null;
  return {
    limit,
    params: (value["params"] ?? false) as Params,
    namespace: (value["namespace"] as string | null | undefined) ?? null,
  };
}

// The defaults for a step's streams, which its worker is told. Either spelling,
// as for cache. Null for none, which isn't the same as an unbounded buffer.
export function parseStreams(value: Json | undefined): StreamsConfig | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const timeoutMs = (value["timeoutMs"] ?? value["timeout_ms"] ?? null) as number | null;
  if (!("buffer" in value) && timeoutMs === null) return null;
  const buffer = (value["buffer"] ?? null) as number | null;
  return { buffer: buffer === -1 ? null : buffer, timeoutMs };
}

// Accepts both spellings: workers send snake case, and the API what the manifest
// topic gave the client.
export function parseCache(value: Json | undefined): CacheConfig | null {
  if (!value) return null;
  const c = value as Stored;
  return {
    params: (c["params"] ?? true) as Params,
    maxAgeMs: ((c["maxAgeMs"] ?? c["max_age_ms"]) as number | null | undefined) ?? null,
    namespace: (c["namespace"] as string | null | undefined) ?? null,
    version: (c["version"] as string | null | undefined) ?? null,
  };
}

export function parseDefer(value: Json | undefined): { params: Params } | null {
  return value ? { params: ((value as Stored)["params"] ?? true) as Params } : null;
}

// A key's value, a list of them, `true` for any, or `false` for none (as a
// step drops one it would otherwise inherit).
export function parseTags(value: Json | undefined): Tags {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return {};
  return Object.fromEntries(
    Object.entries(value).map(([key, values]) => [
      key,
      values === true
        ? true
        : values === false
          ? []
          : (Array.isArray(values) ? values : [values]).map(String),
    ]),
  );
}

export function buildKey(
  params: Params,
  args: Stored[],
  namespace: string,
  version: string | null = null,
): string {
  const indexes = params === true ? args.map((_, i) => i) : params === false ? [] : params;
  const parts = indexes.map((index) => (args[index] ? valueKey(args[index]) : null));
  return sha256(JSON.stringify([namespace, version, ...parts]));
}

// A step overrides the run tag by tag, and an empty list drops the tag.
function effectiveRequires(run: Tags | undefined, step: Tags | undefined): Tags {
  const merged = { ...run, ...step };
  for (const [key, values] of Object.entries(merged)) {
    if (values !== true && values.length === 0) delete merged[key];
  }
  return merged;
}

const hasTags = (tags: Tags | undefined) => !!tags && Object.keys(tags).length > 0;

function stepOptions(spec: StepSpec, runRequires: Tags | undefined): StepOptions {
  const namespace = `${spec.module}:${spec.target}`;
  const options: StepOptions = {
    retries: spec.retries ?? null,
    timeoutMs: spec.timeoutMs ?? 0,
  };
  if (spec.delayMs) options.delayMs = spec.delayMs;
  if (spec.recurrent) options.recurrent = true;
  if (spec.streams) options.streams = spec.streams;
  if (spec.waitFor?.length) options.waitFor = spec.waitFor;
  if (spec.cache) {
    options.cache = spec.cache;
    options.cacheKey = buildKey(
      spec.cache.params,
      spec.arguments,
      spec.cache.namespace ?? namespace,
      spec.cache.version,
    );
  }
  if (spec.defer) options.deferKey = buildKey(spec.defer.params, spec.arguments, namespace);
  // The limit is kept beside the key rather than folded into it, so that targets
  // sharing a namespace are each held to what they declared.
  if (spec.concurrencyGate) {
    options.concurrency = spec.concurrencyGate;
  } else if (spec.concurrency) {
    const { limit, params, namespace: shared } = spec.concurrency;
    options.concurrency = { key: buildKey(params, spec.arguments, shared ?? namespace), limit };
  }
  if (spec.groupGate) options.group = spec.groupGate;
  if (hasTags(spec.requires)) options.requires = spec.requires!;
  const effective = effectiveRequires(runRequires, spec.requires);
  if (hasTags(effective)) options.effectiveRequires = effective;
  return options;
}

function insertStep(
  state: State,
  runId: number,
  number: number,
  parent: Key | null,
  spec: StepSpec,
  options: StepOptions,
  memoKey: string | null,
  requestKey: number | null = null,
) {
  const step = {
    module: spec.module,
    target: spec.target,
    type: spec.type,
    parent_step: parent?.step ?? null,
    arguments: JSON.stringify(spec.arguments),
    options: JSON.stringify(options),
  };
  state.sql.run(
    `INSERT INTO steps (run_id, number, parent_step, parent_attempt, module, target,
       type, arguments, options, memo_key, request_key, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    runId,
    number,
    step.parent_step,
    parent?.attempt ?? null,
    spec.module,
    spec.target,
    spec.type,
    step.arguments,
    step.options,
    memoKey,
    requestKey,
    state.now(),
  );
  return step;
}

const executeAfter = (state: State, spec: StepSpec) =>
  spec.delayMs ? state.now() + spec.delayMs : null;

export function createRun(
  state: State,
  spec: StepSpec,
  workspaceId: number,
  { idempotencyKey = null, parent, catalog = null, delayed = false }: {
    idempotencyKey?: string | null;
    parent?: RunOptions["parent"];
    catalog?: number | null;
    // Whether what it was to be delayed by has already passed.
    delayed?: boolean;
  } = {},
): string {
  const external = state.generateId("R", "runs", 3);
  const runOptions: RunOptions = {};
  if (hasTags(spec.requires)) runOptions.requires = spec.requires!;
  if (spec.memo) runOptions.memo = true;
  if (parent) runOptions.parent = parent;
  if (catalog !== null) runOptions.catalog = catalog;
  if (state.actor) runOptions.createdBy = state.actor;
  const { id: runId } = state.sql.get<{ id: number }>(
    `INSERT INTO runs (external_id, idempotency_key, options, workspace_id, module, target,
       created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING id`,
    external,
    idempotencyKey,
    JSON.stringify(runOptions),
    workspaceId,
    spec.module,
    spec.target,
    state.now(),
  )!;
  state.used++;
  state.topics.touchGroup(QUEUE_GROUP, "");
  const memoKey = spec.memo
    ? buildKey(spec.memo, spec.arguments, `${spec.module}:${spec.target}`)
    : null;
  const options = stepOptions(spec, runOptions.requires);
  const step = insertStep(state, runId, 1, null, spec, options, memoKey);
  schedule(
    state,
    { runId, run: external, step: 1, attempt: 1 },
    1,
    workspaceId,
    step,
    delayed ? null : executeAfter(state, spec),
    [],
    false,
  );
  return external;
}

const REUSABLE_KINDS_EXCLUDED = "('cancelled', 'stream_errored', 'stream_timeout')";

// The latest attempt with this memo key that's still going or that produced a
// value. Anything that failed, was cancelled or handed off isn't reused.
function findMemoised(
  state: State,
  runId: number,
  memoKey: string,
  chain: number[],
): { step: number; attempt: number } | undefined {
  return state.sql.get<{ step: number; attempt: number }>(
    `SELECT e.step, e.attempt
     FROM steps s
     JOIN executions e ON e.run_id = s.run_id AND e.step = s.number
     WHERE s.run_id = ? AND s.memo_key = ?
       AND e.workspace_id IN (${chain.map(() => "?").join(", ")})
       AND (e.result IS NULL OR json_extract(e.result, '$.type') = 'value')
       AND (e.completion_kind IS NULL
         OR e.completion_kind NOT IN ${REUSABLE_KINDS_EXCLUDED})
     ORDER BY e.created_at DESC, e.step DESC, e.attempt DESC LIMIT 1`,
    runId,
    memoKey,
    ...chain,
  );
}

// A memo hit makes an existing step a child of this parent too, once.
function link(state: State, parent: Key, step: number, attempt: number, group: Json): void {
  const owner = state.sql.get<{ parent_step: number | null; parent_attempt: number | null }>(
    "SELECT parent_step, parent_attempt FROM steps WHERE run_id = ? AND number = ?",
    parent.runId,
    step,
  );
  if (owner?.parent_step === parent.step && owner.parent_attempt === parent.attempt) return;
  const row = state.sql.get<{ links: string | null }>(
    "SELECT links FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    parent.runId,
    parent.step,
    parent.attempt,
  )!;
  const links = row.links ? (JSON.parse(row.links) as Json[][]) : [];
  if (links.some(([linked]) => linked === step)) return;
  state.sql.run(
    "UPDATE executions SET links = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify([...links, [step, attempt, group]]),
    parent.runId,
    parent.step,
    parent.attempt,
  );
  state.touchStep(parent.run, parent.step);
}

// A group's limit is registered with its parent, and taken by each child
// submitted into it. The key names the parent, as there's nothing else to it.
function groupGate(state: State, parent: Key, group: number): Gate | undefined {
  const row = state.sql.get<{ groups: string | null }>(
    "SELECT groups FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    parent.runId,
    parent.step,
    parent.attempt,
  );
  const groups = row?.groups ? (JSON.parse(row.groups) as Record<string, [string | null, number]>) : {};
  const limit = groups[group]?.[1] ?? 0;
  if (limit <= 0) return undefined;
  return { key: `${parent.run}:${parent.step}:${parent.attempt}/${group}`, limit };
}

// Opens a group of an execution's children, with a limit on how many of them
// run at once, or none for zero.
export function registerGroup(
  state: State,
  parent: Key,
  group: number,
  name: string | null,
  concurrency: number,
): void {
  const row = state.sql.get<{ groups: string | null }>(
    "SELECT groups FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    parent.runId,
    parent.step,
    parent.attempt,
  )!;
  const groups = row.groups ? (JSON.parse(row.groups) as Record<string, Json>) : {};
  groups[group] = [name, concurrency];
  state.sql.run(
    "UPDATE executions SET groups = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify(groups),
    parent.runId,
    parent.step,
    parent.attempt,
  );
  state.touchStep(parent.run, parent.step);
}

// A step submitted by a running execution, or the one it's memoised to. Or
// the limit that a new step would be past. If the request has a key, and has
// already made a step, that's the answer again.
export function createChild(
  state: State,
  parent: Key,
  workspaceId: number,
  spec: StepSpec,
  group: Json,
  requestKey: number | null = null,
): string | Exceeded {
  if (requestKey !== null) {
    const made = state.sql.get<{ number: number }>(
      `SELECT number FROM steps
       WHERE run_id = ? AND parent_step = ? AND parent_attempt = ? AND request_key = ?`,
      parent.runId,
      parent.step,
      parent.attempt,
      requestKey,
    );
    if (made) return `${parent.run}:${made.number}:1`;
  }

  const run = state.sql.get<{ options: string }>(
    "SELECT options FROM runs WHERE id = ?",
    parent.runId,
  )!;
  const runOptions = JSON.parse(run.options) as RunOptions;
  const memo = spec.memo ?? (runOptions.memo ? true : null);
  const memoKey = memo ? buildKey(memo, spec.arguments, `${spec.module}:${spec.target}`) : null;
  if (memoKey !== null) {
    const hit = findMemoised(state, parent.runId, memoKey, state.chain(workspaceId));
    if (hit) {
      link(state, parent, hit.step, hit.attempt, group);
      return `${parent.run}:${hit.step}:${hit.attempt}`;
    }
  }

  const { number } = state.sql.get<{ number: number }>(
    "SELECT MAX(number) + 1 AS number FROM steps WHERE run_id = ?",
    parent.runId,
  )!;
  const past = exceeded(state, "runSteps", number - 1) ?? queueFull(state);
  if (past) return past;
  const options = stepOptions(
    { ...spec, groupGate: typeof group === "number" ? groupGate(state, parent, group) : undefined },
    runOptions.requires,
  );
  if (typeof group === "number") options.groupId = group;
  const step = insertStep(state, parent.runId, number, parent, spec, options, memoKey, requestKey);
  schedule(
    state,
    { ...parent, step: number, attempt: 1 },
    1,
    workspaceId,
    step,
    executeAfter(state, spec),
    [],
    false,
  );
  state.touchStep(parent.run, number);
  state.touchStep(parent.run, parent.step);
  return `${parent.run}:${number}:1`;
}
