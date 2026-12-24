// The worker protocol: what a worker's connection can ask for.

import { type AssetEntries, assetSummary, getAsset, putAsset } from "./assets.ts";
import {
  get as getCatalog,
  missingAsset,
  isCatalogWait,
  publish as publishCatalog,
  recordWon,
  validPath,
  waitFor as catalogWaitFor,
} from "./catalog.ts";
import { updateCheckpoints } from "./checkpoints.ts";
import { declared as targetsDeclared } from "./fleet.ts";
import { closeInput, isInputId, openInput, recordInputDependency, submitInput } from "./inputs.ts";
import {
  abort,
  cancel,
  cancelDescendants,
  complete,
  executionKey,
  latest,
  outcome,
  park,
  recordDependency,
  recordResult,
  recordResultDependency,
  suspend,
} from "./lifecycle.ts";
import type { Session, State, Retries, Tags } from "./state.ts";
import { targetKey } from "./state.ts";
import {
  createChild,
  parseCache,
  parseConcurrency,
  parseDefer,
  parseStreams,
  parseTags,
  registerGroup,
} from "./steps.ts";
import type { Params } from "./steps.ts";
import {
  isStreamWait,
  ack,
  append,
  closeFromWorker,
  register,
  streamExists,
  subscribe,
  unsubscribe,
  waitKey,
} from "./streams.ts";
import type { Json } from "./topics.ts";
import { type Stored, formatValue, referencedRuns } from "./values.ts";

export interface WorkerMessage {
  id?: number;
  request: string;
  params: Json[];
}

export function normaliseRetries(value: Json | undefined): Retries | null {
  if (!value) return null;
  const r = value as Stored;
  return {
    limit: (r["limit"] as number | null | undefined) ?? null,
    backoffMinMs: ((r["backoffMinMs"] ?? r["backoff_min_ms"]) as number) ?? 0,
    backoffMaxMs: ((r["backoffMaxMs"] ?? r["backoff_max_ms"]) as number) ?? 0,
  };
}

// The run an execution, step, stream or input id belongs to.
const runOf = (id: Json | undefined): string[] => {
  const run = typeof id === "string" ? /^([^:/]+)[:/]/.exec(id)?.[1] : undefined;
  return run === undefined ? [] : [run];
};

const valuesIn = (values: Json | undefined): string[] =>
  values && typeof values === "object" && !Array.isArray(values)
    ? Object.values(values).flatMap(referencedRuns)
    : [];

// The other runs a message names, by the fields that carry ids, which may be
// archived: those it only reads, and those it may change. What an execution
// sends about itself, or as a parent, names a run that's running, so hot.
export function namedRuns(message: WorkerMessage): { reads: string[]; writes: string[] } {
  const { params } = message;
  const handles = (index: number) =>
    Array.isArray(params[index])
      ? (params[index] as Json[]).flatMap((h) =>
          h && typeof h === "object" && !Array.isArray(h) ? runOf(h["id"]) : [],
        )
      : [];
  switch (message.request) {
    case "select":
      // An open input brings its run back once it's loaded: see `openInput`.
      return { reads: handles(0), writes: [] };
    case "cancel":
      return { reads: [], writes: handles(0) };
    // A subscription is delivered from the hot stream, for as long as it lasts.
    case "stream_subscribe":
      return { reads: [], writes: runOf(params[2]) };
    case "suspend": {
      const wait = params[2];
      const stream = wait && typeof wait === "object" && !Array.isArray(wait) ? wait["stream_id"] : undefined;
      return { reads: runOf(stream), writes: [] };
    }
    case "put_result":
      return { reads: referencedRuns(params[1]), writes: [] };
    case "submit":
      return {
        reads: Array.isArray(params[3]) ? params[3].flatMap(referencedRuns) : [],
        writes: [],
      };
    case "catalog_publish":
      return { reads: referencedRuns(params[2]), writes: [] };
    case "stream_append":
      return { reads: referencedRuns(params[3]), writes: [] };
    case "checkpoint_update":
      return { reads: valuesIn(params[1]), writes: [] };
    case "submit_input":
      return { reads: valuesIn(params[2]), writes: [] };
    default:
      return { reads: [], writes: [] };
  }
}

// The list of these targets, which is kept once however many sessions say it
// (see `target_sets`): the one there is, or a new one.
function targetSet(state: State, targets: Set<string>): number {
  const list = JSON.stringify([...targets]);
  const found = state.sql.get<{ id: number }>("SELECT id FROM target_sets WHERE targets = ?", list);
  if (found) return found.id;
  return state.sql.get<{ id: number }>(
    "INSERT INTO target_sets (targets) VALUES (?) RETURNING id",
    list,
  )!.id;
}

export function workerMessage(state: State, session: Session, message: WorkerMessage): void {
  const { params } = message;
  const conn = session.conn!;
  const invalid = () => state.close(conn, "execution_invalid");
  const owns = (id: Json | undefined) =>
    session.running.has(id as string) || ownedByRow(state, session, id as string);

  switch (message.request) {
    case "declare_targets": {
      const declared = params[0] as Record<string, Record<string, string[]>>;
      // In order, so that the same targets are the same list however a worker
      // came to say them.
      session.targets = new Set(
        Object.entries(declared)
          .flatMap(([module, byType]) =>
            Object.values(byType).flatMap((names) =>
              names.map((name) => targetKey(session.workspaceId, module, name)),
            ),
          )
          .sort(),
      );
      session.concurrency = (params[1] as number) ?? 0;
      targetsDeclared(state, session);
      state.sql.run(
        "UPDATE sessions SET target_set_id = ?, concurrency = ?, idle_at = ? WHERE id = ?",
        targetSet(state, session.targets),
        session.concurrency,
        session.idleAt,
        session.id,
      );
      state.touchSession(session);
      return;
    }
    case "session_draining":
      if (session.draining) return;
      session.draining = true;
      state.sql.run("UPDATE sessions SET draining_at = ? WHERE id = ?", state.now(), session.id);
      return;
    case "started":
      return;
    // Says that everything the worker sent before this has been handled, so
    // that it needn't keep it to send again. (A pong wouldn't: a host can have
    // it sent before the engine has seen what came first.)
    case "sync":
      if (message.id !== undefined) state.send(conn, [2, message.id, null]);
      return;
    case "record_heartbeats": {
      const reported = params[0] as Record<string, number>;
      for (const id of Object.keys(reported)) {
        if (session.running.has(id)) session.running.set(id, true);
        else if (finishedOn(state, session, id)) state.command(conn, "abort", [id]);
      }
      // One that's never been reported may only just have been sent.
      for (const [id, seen] of [...session.running]) {
        if (seen && !(id in reported)) complete(state, id, { type: "abandoned" });
      }
      return;
    }
    case "put_result":
      if (!owns(params[0])) return invalid();
      recordResult(state, params[0] as string, {
        type: "value",
        value: formatValue(params[1] as Json[], state),
      });
      return;
    case "put_error": {
      if (!owns(params[0])) return invalid();
      const [type, errorMessage, frames, retryable] = params[1] as [
        string,
        string,
        [string, number, string, string][],
        boolean | undefined,
      ];
      recordResult(state, params[0] as string, {
        type: "error",
        error: {
          type,
          message: errorMessage,
          frames: frames.map(([file, line, name, code]) => ({ file, line, name, code })),
        },
        retry: null,
        retryable: retryable ?? null,
      });
      return;
    }
    case "put_timeout": {
      if (!owns(params[0])) return invalid();
      const id = params[0] as string;
      recordResult(state, id, { type: "timeout" });
      const key = executionKey(state, id);
      if (key) cancelDescendants(state, key);
      return;
    }
    case "suspend": {
      if (!owns(params[0])) return invalid();
      // A consumer that suspended mid-stream is held until the stream reaches
      // the item it stopped at, or closes.
      const wait = params[2] as Stored | null | undefined;
      const valid =
        wait?.["stream_id"] === undefined ||
        (typeof wait["stream_id"] === "string" &&
          Number.isInteger(wait["sequence"]) &&
          (wait["sequence"] as number) >= 0);
      if (!valid) return state.close(conn, "protocol_error");
      const id = params[0] as string;
      const dependencies =
        typeof wait?.["stream_id"] === "string"
          ? [waitKey(wait["stream_id"], wait["sequence"] as number)]
          : [];
      // One that asked for a catalog path's next version is held until the
      // path has one newer than it could see.
      if (wait?.["stream_id"] === undefined && wait?.["path"] !== undefined) {
        const path = wait["path"];
        if (!validPath(path)) return refuseCatalogWait(state, id, path);
        dependencies.push(catalogWaitFor(state, executionKey(state, id)!, path, null));
      }
      const executeAfter = (params[1] as number | null) ?? null;
      suspend(state, id, executeAfter, dependencies, false);
      return;
    }
    case "catalog_publish":
      if (!owns(params[0])) return invalid();
      return catalogPublish(state, session, message);
    case "catalog_get":
      if (!owns(params[0])) return invalid();
      return catalogGet(state, session, message);
    case "stream_register":
      if (!owns(params[0])) return invalid();
      return register(state, conn, message.id!, params);
    case "stream_append":
      if (!owns(params[0])) return invalid();
      return append(state, conn, params);
    case "stream_close":
      if (!owns(params[0])) return invalid();
      return closeFromWorker(state, conn, params);
    case "stream_subscribe":
      if (!owns(params[1])) return invalid();
      return subscribe(state, conn, params);
    case "stream_ack":
      if (!owns(params[0])) return invalid();
      return ack(state, conn, params);
    case "stream_unsubscribe":
      if (!owns(params[0])) return invalid();
      return unsubscribe(state, params);
    case "submit":
      return submit(state, session, message);
    case "register_group": {
      const [parent, group, name, concurrency] = params as [string, number, string | null, Json];
      if (!owns(parent)) return invalid();
      // Anything but a positive whole number is no limit.
      const limit =
        typeof concurrency === "number" && Number.isInteger(concurrency) && concurrency > 0
          ? concurrency
          : 0;
      registerGroup(state, executionKey(state, parent)!, group, name ?? null, limit);
      return;
    }
    case "select":
      return select(state, session, message);
    case "put_asset": {
      if (!owns(params[0])) return invalid();
      return persistAsset(state, session, message);
    }
    case "get_asset": {
      if (!owns(params[1])) return invalid();
      return readAsset(state, session, message);
    }
    case "cancel": {
      const [handles, from] = params as [Stored[], string];
      if (!owns(from)) return invalid();
      // Only an execution or an input can be cancelled.
      const cancellable = handles.every(
        (h) => (h["type"] === "execution" || h["type"] === "input") && typeof h["id"] === "string",
      );
      if (!cancellable) return state.send(conn, [3, message.id!, "invalid_handle"]);
      for (const handle of handles) {
        if (handle["type"] === "execution") cancel(state, handle["id"] as string);
        else closeInput(state, handle["id"] as string, "cancelled");
      }
      state.send(conn, [2, message.id!, null]);
      return;
    }
    case "submit_input":
      if (!owns(params[0])) return invalid();
      return askInput(state, session, message);
    case "checkpoint_update": {
      if (!owns(params[0])) return invalid();
      const [id, set, reset] = params as [string, Record<string, Json[]>, string[]];
      const values = Object.fromEntries(
        Object.entries(set ?? {}).map(([name, value]) => [name, formatValue(value, state)]),
      );
      const result = updateCheckpoints(state, executionKey(state, id)!, values, reset ?? []);
      if (message.id === undefined) return;
      if (result === "completed") state.send(conn, [3, message.id, "execution_completed"]);
      else state.send(conn, [2, message.id, null]);
      return;
    }
    case "define_metric": {
      if (!owns(params[0])) return invalid();
      const [id, key, definition] = params as [string, Json, Json];
      if (typeof key !== "string") return state.close(conn, "protocol_error");
      defineMetric(state, id, key, (definition ?? {}) as Stored);
      return;
    }
    case "notify_terminated": {
      for (const id of params[0] as string[]) {
        if (session.running.has(id)) complete(state, id, { type: "crashed" });
      }
      return;
    }
    default:
      // Not implemented yet: answer anything that's waiting for a reply.
      if (message.id !== undefined) state.send(conn, [3, message.id, "not_implemented"]);
  }
}

// A wait on a path that isn't one can't gate anything, and a successor that
// isn't gated would only run at once and ask again, so the execution fails.
// It's waiting to be stopped, which an error wouldn't do, so it's told to.
function refuseCatalogWait(state: State, id: string, path: Json): void {
  recordResult(state, id, {
    type: "error",
    error: {
      type: "InvalidCatalogPath",
      message: `invalid catalog path: ${JSON.stringify(path)}`,
      frames: [],
    },
    retry: null,
    retryable: false,
  });
  abort(state, id);
}

function catalogPublish(state: State, session: Session, message: WorkerMessage): void {
  const [id, path, value, key] = message.params as [string, Json, Json[], Json | undefined];
  const fail = (error: string) => state.send(session.conn!, [3, message.id!, error]);
  if (!validPath(path)) return fail("invalid_path");
  const stored = formatValue(value, state);
  if (missingAsset(stored)) return fail("asset_not_found");
  const publisher = executionKey(state, id)!;
  const { workspace_id } = state.sql.get<{ workspace_id: number }>(
    "SELECT workspace_id FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    publisher.runId,
    publisher.step,
    publisher.attempt,
  )!;
  const { number } = publishCatalog(
    state,
    path,
    workspace_id,
    stored,
    publisher,
    requestKey(key),
  );
  state.send(session.conn!, [2, message.id!, number]);
}

function catalogGet(state: State, session: Session, message: WorkerMessage): void {
  const [id, path, number] = message.params as [string, Json, Json];
  const fail = (error: string) => state.send(session.conn!, [3, message.id!, error]);
  if (!validPath(path)) return fail("invalid_path");
  const found = getCatalog(
    state,
    executionKey(state, id)!,
    path,
    typeof number === "number" ? number : null,
  );
  if (found === "invisible") return fail("invisible");
  state.send(session.conn!, [2, message.id!, found as Json]);
}

// One the worker's still running that's finished, though nothing here says so:
// memory only keeps what's unfinished, so one that was cancelled while the
// worker had it can be forgotten. It's told again to stop.
function finishedOn(state: State, session: Session, id: string): boolean {
  const key = executionKey(state, id);
  if (!key) return false;
  const row = state.sql.get<{ session_id: number | null; completed_at: number | null }>(
    "SELECT session_id, completed_at FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  return row?.session_id === session.id && row.completed_at !== null;
}

function ownedByRow(state: State, session: Session, id: string): boolean {
  const key = executionKey(state, id);
  if (!key) return false;
  const row = state.sql.get<{ session_id: number | null }>(
    "SELECT session_id FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  return row?.session_id === session.id;
}

// What a worker calls a request that makes something, for it to be known if it's
// sent again. Without one, it's taken as new.
const requestKey = (value: Json | undefined): number | null =>
  Number.isSafeInteger(value) ? (value as number) : null;

function submit(state: State, session: Session, message: WorkerMessage): void {
  const [
    module,
    target,
    type,
    args,
    parent,
    group,
    waitFor,
    cache,
    defer,
    memo,
    delayMs,
    retries,
    recurrent,
    requires,
    timeoutMs,
    streams,
    concurrency,
    key,
  ] = message.params as [
    string,
    string,
    string,
    Json[][],
    string,
    Json,
    number[] | null,
    Json,
    Json,
    Params | null,
    number | null,
    Json,
    boolean | null,
    Json,
    number | null | undefined,
    Json,
    Json,
    Json | undefined,
  ];
  if (!session.running.has(parent)) return state.close(session.conn!, "execution_invalid");
  const id = createChild(
    state,
    executionKey(state, parent)!,
    session.workspaceId,
    {
      module,
      target,
      type,
      arguments: args.map((a) => formatValue(a, state)),
      waitFor,
      cache: parseCache(cache),
      defer: parseDefer(defer),
      memo,
      delayMs,
      retries: normaliseRetries(retries),
      recurrent: recurrent === true,
      requires: parseTags(requires),
      timeoutMs: timeoutMs ?? 0,
      streams: parseStreams(streams),
      concurrency: parseConcurrency(concurrency),
    },
    group,
    requestKey(key),
  );
  if (typeof id !== "string") {
    return state.send(session.conn!, [3, message.id!, "limit_exceeded", id]);
  }
  state.send(session.conn!, [2, message.id!, [id, module, target]]);
}

function persistAsset(state: State, session: Session, message: WorkerMessage): void {
  const [from, name, entries] = message.params as [string, string | null, AssetEntries];
  const { id, summary } = putAsset(state, name ?? null, entries);
  const key = executionKey(state, from)!;
  const row = state.sql.get<{ assets: string | null }>(
    "SELECT assets FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  )!;
  state.sql.run(
    "UPDATE executions SET assets = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify({ ...(row.assets ? (JSON.parse(row.assets) as Stored) : {}), [id]: summary }),
    key.runId,
    key.step,
    key.attempt,
  );
  state.touchStep(key.run, key.step);
  state.send(session.conn!, [
    2,
    message.id!,
    [id, summary.name, summary.totalCount, summary.totalSize],
  ]);
}

// A metric's definition, as the run topic shows it. A key is defined once per
// attempt: the adapter only sends it again unchanged, so the first stands.
function defineMetric(state: State, id: string, metric: string, definition: Stored): void {
  const string = (name: string) =>
    typeof definition[name] === "string" ? (definition[name] as string) : null;
  const number = (name: string) =>
    typeof definition[name] === "number" ? (definition[name] as number) : null;
  const key = executionKey(state, id)!;
  const row = state.sql.get<{ metrics: string | null }>(
    "SELECT metrics FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  )!;
  const metrics = row.metrics ? (JSON.parse(row.metrics) as Stored) : {};
  if (metric in metrics) return;
  metrics[metric] = {
    group: string("group"),
    groupUnits: string("group_units"),
    groupLower: number("group_lower"),
    groupUpper: number("group_upper"),
    scale: string("scale"),
    units: string("units"),
    progress: definition["progress"] === true,
    lower: number("lower"),
    upper: number("upper"),
  };
  state.sql.run(
    "UPDATE executions SET metrics = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify(metrics),
    key.runId,
    key.step,
    key.attempt,
  );
  state.touchStep(key.run, key.step);
}

function readAsset(state: State, session: Session, message: WorkerMessage): void {
  const [id, from] = message.params as [string, string];
  const asset = getAsset(state, id);
  if (!asset) return state.send(session.conn!, [3, message.id!, "not_found"]);
  recordDependency(state, executionKey(state, from)!, id, {
    type: "asset",
    assetId: id,
    asset: assetSummary(state.sql, id),
  });
  state.send(session.conn!, [2, message.id!, asset.entries]);
}

function askInput(state: State, session: Session, message: WorkerMessage): void {
  const [from, template, placeholders, schema, key, title, actions, initial, requires] =
    message.params as [
      string,
      string,
      Record<string, Json[]> | null,
      string | null,
      string | null,
      string | null,
      Json,
      Json,
      Json,
    ];
  const result = submitInput(state, executionKey(state, from)!, session.workspaceId, {
    template,
    placeholders: Object.fromEntries(
      Object.entries(placeholders ?? {}).map(([name, value]) => [
        name,
        formatValue(value, state),
      ]),
    ),
    schema: schema ?? null,
    key: key ?? null,
    title: title ?? null,
    actions: actions ?? null,
    initial: initial ?? null,
    requires: parseTags(requires) as Tags,
  });
  state.send(
    session.conn!,
    "error" in result ? [3, message.id!, result.error] : [2, message.id!, result.id],
  );
}

function select(state: State, session: Session, message: WorkerMessage): void {
  const [handles, from, timeoutMs, suspends, cancelRemaining = false] = message.params as [
    Stored[],
    string,
    number | null,
    boolean,
    boolean?,
  ];
  const conn = session.conn!;
  const reply = (value: Json) => state.send(conn, [2, message.id!, value]);
  if (!session.running.has(from)) return state.close(conn, "execution_invalid");
  const kinds = ["execution", "input", "stream", "catalog"];
  if (handles.some((h) => !kinds.includes(h["type"] as string))) {
    return state.send(conn, [3, message.id!, "not_implemented"]);
  }
  // A catalog handle asks for the first version at a path after a number, or
  // after whatever the execution can see. It's answered with that number.
  const catalogs = handles.filter((h) => h["type"] === "catalog");
  if (catalogs.some((h) => !validPath(h["path"]))) {
    return state.send(conn, [3, message.id!, "invalid_path"]);
  }
  const numberOf = (h: Stored) => (h["number"] ?? null) as number | null;
  const badNumber = (n: number | null) => n !== null && !(Number.isInteger(n) && n >= 0);
  if (catalogs.some((h) => badNumber(numberOf(h)))) {
    return state.close(conn, "protocol_error");
  }
  // A stream handle asks whether the stream has reached a sequence. It's
  // answered without a value: the item reaches the consumer by subscription.
  const streams = handles.filter((h) => h["type"] === "stream");
  const sequenceOf = (h: Stored) => (h["sequence"] ?? 0) as number;
  if (streams.some((h) => !Number.isInteger(sequenceOf(h)) || sequenceOf(h) < 0)) {
    return state.close(conn, "protocol_error");
  }
  if (streams.some((h) => !streamExists(state, h["id"] as string))) {
    return state.send(conn, [3, message.id!, "not_found"]);
  }
  const inputs = handles.map((h) =>
    h["type"] === "input" ? openInput(state, h["id"] as string) : undefined,
  );
  if (handles.some((h, i) => h["type"] === "input" && !inputs[i])) {
    return state.send(conn, [3, message.id!, "input_not_found"]);
  }
  const reader = executionKey(state, from)!;
  for (const [index, handle] of handles.entries()) {
    const input = inputs[index];
    if (input) recordInputDependency(state, reader, input);
    else if (handle["type"] === "execution") {
      recordResultDependency(state, reader, handle["id"] as string);
    }
  }
  const ids = handles.map((h) =>
    h["type"] === "stream"
      ? waitKey(h["id"] as string, sequenceOf(h))
      : h["type"] === "catalog"
        ? catalogWaitFor(state, reader, h["path"] as string, numberOf(h))
        : latest(state, h["id"] as string),
  );
  for (const [index, id] of ids.entries()) {
    const result = outcome(state, id);
    if (!result) continue;
    if (isCatalogWait(id)) recordWon(state, reader, id);
    if (cancelRemaining) state.losers.push(...ids);
    return reply({ winner: index, ...result });
  }
  if (timeoutMs === 0) {
    reply(null);
    if (suspends) suspend(state, from, null, ids, true);
    return;
  }
  park(state, {
    sessionId: session.id,
    requestId: message.id!,
    from,
    handles: ids,
    expiresAt: timeoutMs === null ? null : state.now() + timeoutMs,
    suspend: suspends,
    cancelRemaining,
  });
}

// Cancels the executions that lost to something else a call was waiting on,
// unless they've finished since. An input is left: it's the same one whenever
// the run asks it again, so a step that's run again would find it cancelled.
// Streams and catalog paths have nothing to cancel. Gives whether there was
// anything.
export function cancelLosers(state: State): boolean {
  const losers = state.losers;
  state.losers = [];
  for (const id of losers) {
    if (isStreamWait(id) || isCatalogWait(id) || isInputId(id) || outcome(state, id)) continue;
    cancel(state, id);
  }
  return losers.length > 0;
}
