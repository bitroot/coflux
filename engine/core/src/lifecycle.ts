// An execution from being scheduled to being finished, and what comes after it:
// retries, suspensions, reruns and cancellation.

import {
  catalogOutcome,
  indexCatalogWait,
  isCatalogWait,
  recordCatalogWait,
  unindexCatalogWait,
} from "./catalog.ts";
import { idled } from "./fleet.ts";
import { inputOutcome, isInputId, readInput, recordInputDependency, touchDependedInputs } from "./inputs.ts";
import {
  type ExecutionRef,
  contendDefer,
  findCached,
  storeCacheEntry,
  track,
  untrack,
} from "./reuse.ts";
import { archivedExecution, stepTarget } from "./runrows.ts";
import type { Queued, Session, State, StepOptions, Waiter } from "./state.ts";
import { WORKSPACE_ACTIVE } from "./state.ts";
import { relinquish } from "./limits.ts";
import { createRun } from "./steps.ts";
import {
  closures,
  dropSubscriptions,
  endStreams,
  isStreamWait,
  parseWait,
  producerResumed,
  producing,
  recordStreamDependency,
  waitAdded,
  waitOutcome,
  waitsDropped,
} from "./streams.ts";
import type { Json } from "./topics.ts";
import { CAUSES, type Cause } from "./usage.ts";
import {
  type Stored,
  argumentReferences,
  isNullValue,
  parseExecutionId,
  wireValue,
} from "./values.ts";

export const COMPLETION_KINDS: Record<string, string> = {
  value: "succeeded",
  error: "errored",
  abandoned: "abandoned",
  crashed: "crashed",
  timeout: "timeout",
  cancelled: "cancelled",
  suspended: "suspended",
};

const FAILURE_KINDS = new Set(["errored", "abandoned", "crashed", "timeout"]);

// Results that stand for another execution's, shown nested inside them.
const HANDOFFS = new Set(["cached", "deferred", "spawned"]);

// In `execution_waits`, alongside any-of and all-of: not holding the execution
// back, as it's finished, but waiting to be told how what it handed off to ended.
export const HANDOFF_WAIT = 2;

export interface Key {
  runId: number;
  run: string;
  step: number;
  attempt: number;
}

// An archived run's executions aren't found here: whatever means to change one
// brings its run back first, and anything else treats it as gone.
export function executionKey(state: State, id: string): Key | undefined {
  const { run, step, attempt } = parseExecutionId(id);
  const row = state.sql.get<{ id: number }>(
    "SELECT id FROM runs WHERE external_id = ? AND archived IS NULL",
    run,
  );
  return row && { runId: row.id, run, step, attempt };
}

export const executionId = (key: Key, attempt = key.attempt) =>
  `${key.run}:${key.step}:${attempt}`;

function workspaceOf(state: State, key: Key): { id: number; external: string } {
  const row = state.sql.get<{ id: number; external_id: string }>(
    `SELECT w.id, w.external_id FROM executions e
     JOIN workspaces w ON w.id = e.workspace_id
     WHERE e.run_id = ? AND e.step = ? AND e.attempt = ?`,
    key.runId,
    key.step,
    key.attempt,
  )!;
  return { id: row.id, external: row.external_id };
}

interface StepRow {
  module: string;
  target: string;
  type: string;
  parent_step: number | null;
  arguments: string;
  options: string;
}

function touch(state: State, key: Key): void {
  state.touchStep(key.run, key.step);
}

// What an execution is, wherever it is: hot, or in a loaded bundle.
function reference(state: State, id: string): ExecutionRef | null {
  const { run, step } = parseExecutionId(id);
  const target = stepTarget(state, run, step);
  return target ? { executionId: id, ...target } : null;
}

// An execution's result and successor. One in an archived run is read from its
// bundle, if that's loaded: it's settled, so this is all there will ever be.
function resultRow(
  state: State,
  id: string,
): { result: string | null; successor: number | null } | undefined {
  const key = executionKey(state, id);
  if (!key) return archivedExecution(state, id);
  return state.sql.get<{ result: string | null; successor: number | null }>(
    "SELECT result, successor FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
}

const attemptOf = (id: string, attempt: number) => {
  const { run, step } = parseExecutionId(id);
  return `${run}:${step}:${attempt}`;
};

// Whatever a new execution was deferred onto, or was deferred onto it. One of the
// two is the execution being created, which isn't in line yet.
function defer(state: State, id: string): boolean {
  const deferral = contendDefer(state, id);
  if (!deferral) return false;
  const { from, to } = deferral;
  const key = executionKey(state, from)!;
  if (from !== id) {
    state.dequeue(key.runId, key.run, key.step, key.attempt);
    dropWaits(state, key);
  }
  handoff(state, key, "deferred", reference(state, to)!);
  return from === id;
}

// Puts an execution in line, unless it's waiting on something.
export function schedule(
  state: State,
  key: Key,
  attempt: number,
  workspaceId: number,
  step: StepRow,
  executeAfter: number | null,
  dependencies: string[],
  anyOf: boolean,
  cause: Cause = "first",
): void {
  const now = state.now();
  state.sql.run(
    `INSERT INTO executions (run_id, step, attempt, workspace_id, execute_after, created_at, cause)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
    key.runId,
    key.step,
    attempt,
    workspaceId,
    executeAfter,
    now,
    CAUSES.indexOf(cause),
  );
  const queued = queuedFrom(key, attempt, workspaceId, step, executeAfter, now);
  const id = executionId(key, attempt);
  track(state, id, queued, now);
  if (defer(state, id)) return;

  const waits = (dependency: string, any: boolean) => {
    state.sql.run(
      `INSERT INTO execution_waits (run_id, step, attempt, dependency, any_of)
       VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
      key.runId,
      key.step,
      attempt,
      dependency,
      any ? 1 : 0,
    );
    if (isStreamWait(dependency)) waitAdded(state, dependency);
  };
  const required = awaitedArguments(state, step, queued.options);
  for (const dependency of required) waits(dependency, false);
  const pending = dependencies.filter((id) => !outcome(state, id));
  // First-wins, so one that's already done means there's nothing to wait for.
  const gated = anyOf ? pending.length === dependencies.length : true;
  if (gated) for (const dependency of pending) waits(dependency, anyOf);
  if (required.length > 0 || (gated && pending.length > 0)) return;
  admit(state, queued);
}

// Arguments it's been told to wait for that have no result yet.
function awaitedArguments(state: State, step: StepRow, options: StepOptions): string[] {
  if (!options.waitFor) return [];
  return argumentReferences(JSON.parse(step.arguments) as Stored[], options.waitFor)
    .map((reference) => latest(state, reference["executionId"] as string))
    .filter((id) => !outcome(state, id));
}

// An execution has nothing left to wait for: whether it needs a worker at all is
// decided here. A paused workspace decides nothing, and looks again when resumed.
export function admit(state: State, queued: Queued): void {
  if (queued.executeAfter !== null && queued.executeAfter > state.now()) {
    state.delayed.push(queued);
    return;
  }
  if (state.workspaces.get(queued.workspaceId)?.state === WORKSPACE_ACTIVE) {
    const key = {
      runId: queued.runId,
      run: queued.runExternalId,
      step: queued.step,
      attempt: queued.attempt,
    };
    const hit = queued.attempt === 1 ? findCached(state, executionId(key), queued) : null;
    if (hit) return handoff(state, key, "cached", hit.execution, hit.result ?? undefined);
    if (queued.type === "workflow" && queued.child) return spawn(state, key, queued);
  }
  state.enqueue(queued);
}

// A workflow submitted by a step gets its own run. Nothing runs the step itself,
// which stands for that run from then on.
function spawn(state: State, key: Key, queued: Queued): void {
  const id = executionId(key);
  // Or the new run's first step would find this as an identical one in flight.
  untrack(state, id);
  const { module, target, options } = queued;
  const run = createRun(
    state,
    {
      module,
      target,
      type: "workflow",
      arguments: JSON.parse(queued.arguments) as Stored[],
      cache: options.cache,
      retries: options.retries,
      requires: options.effectiveRequires,
      streams: options.streams,
      timeoutMs: options.timeoutMs,
      recurrent: options.recurrent,
      // Between one recurrence and the next. The step that spawned the run has
      // already waited for it before the first.
      delayMs: options.recurrent ? options.delayMs : undefined,
      // Nothing runs the step that spawned the run, so the limits it was under
      // pass to the run's first step.
      concurrencyGate: options.concurrency,
      groupGate: options.group,
    },
    queued.workspaceId,
    { parent: { executionId: id, module, target }, delayed: true },
  );
  handoff(state, key, "spawned", { executionId: `${run}:1:1`, module, target });
}

// Ends an execution in favour of another's result, which it's given as it stands,
// or when it's known.
function handoff(
  state: State,
  key: Key,
  kind: string,
  execution: ExecutionRef,
  known?: Stored,
): void {
  const id = executionId(key);
  untrack(state, id);
  const target = latest(state, execution.executionId);
  const inner = known ?? finalResult(state, target);
  const now = state.now();
  state.sql.run(
    `UPDATE executions SET result = ?, result_at = ?, completion_kind = ?, completed_at = ?
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    JSON.stringify({ type: kind, createdBy: null, execution, result: inner }),
    now,
    kind,
    now,
    key.runId,
    key.step,
    key.attempt,
  );
  touch(state, key);
  if (inner) {
    resolved(state, id);
    return;
  }
  state.sql.run(
    `INSERT INTO execution_waits (run_id, step, attempt, dependency, any_of)
     VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
    key.runId,
    key.step,
    key.attempt,
    target,
    HANDOFF_WAIT,
  );
}

// What an execution handed off to has ended, so it can show how.
function settle(
  state: State,
  { run_id, step, attempt }: { run_id: number; step: number; attempt: number },
  dependency: string,
): void {
  state.sql.run(
    `DELETE FROM execution_waits
     WHERE run_id = ? AND step = ? AND attempt = ? AND dependency = ?`,
    run_id,
    step,
    attempt,
    dependency,
  );
  const row = state.sql.get<{ external_id: string; result: string }>(
    `SELECT r.external_id, e.result FROM executions e JOIN runs r ON r.id = e.run_id
     WHERE e.run_id = ? AND e.step = ? AND e.attempt = ?`,
    run_id,
    step,
    attempt,
  )!;
  const result = JSON.parse(row.result) as Stored;
  state.sql.run(
    "UPDATE executions SET result = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify({ ...result, result: finalResult(state, dependency) }),
    run_id,
    step,
    attempt,
  );
  const key = { runId: run_id, run: row.external_id, step, attempt };
  touch(state, key);
  resolved(state, executionId(key));
}

export function queuedFrom(
  key: { runId: number; run: string; step: number },
  attempt: number,
  workspaceId: number,
  step: StepRow,
  executeAfter: number | null,
  createdAt: number,
): Queued {
  return {
    runId: key.runId,
    runExternalId: key.run,
    step: key.step,
    attempt,
    workspaceId,
    module: step.module,
    target: step.target,
    type: step.type,
    child: step.parent_step !== null,
    arguments: step.arguments,
    options: JSON.parse(step.options) as StepOptions,
    executeAfter,
    createdAt,
  };
}

function loadStep(state: State, key: Key): StepRow {
  return state.sql.get<StepRow>(
    `SELECT module, target, type, parent_step, arguments, options FROM steps
     WHERE run_id = ? AND number = ?`,
    key.runId,
    key.step,
  )!;
}

// A new attempt at a step, and why. Whoever was waiting for the last one waits
// for this one.
export function successor(
  state: State,
  key: Key,
  cause: Cause,
  executeAfter: number | null,
  dependencies: string[] = [],
  anyOf = false,
  workspaceId = workspaceOf(state, key).id,
): number {
  const { attempt } = state.sql.get<{ attempt: number }>(
    "SELECT MAX(attempt) + 1 AS attempt FROM executions WHERE run_id = ? AND step = ?",
    key.runId,
    key.step,
  )!;
  const step = loadStep(state, key);
  schedule(state, key, attempt, workspaceId, step, executeAfter, dependencies, anyOf, cause);
  const from = executionId(key);
  const to = executionId(key, attempt);
  state.sql.run(
    "UPDATE execution_waits SET dependency = ? WHERE dependency = ?",
    to,
    from,
  );
  for (const waiter of state.waiting.get(from) ?? []) {
    waiter.handles = waiter.handles.map((h) => (h === from ? to : h));
    state.sql.run(
      "UPDATE parked_calls SET handles = ? WHERE session_id = ? AND request_id = ?",
      JSON.stringify(waiter.handles),
      waiter.sessionId,
      waiter.requestId,
    );
    let waiters = state.waiting.get(to);
    if (!waiters) state.waiting.set(to, (waiters = new Set()));
    waiters.add(waiter);
  }
  state.waiting.delete(from);
  return attempt;
}

function retryAttempt(
  state: State,
  key: Key,
  { retries }: StepOptions,
  retryable: boolean,
): number | null {
  if (!retryable || !retries) return null;
  const { limit, backoffMinMs, backoffMaxMs } = retries;
  if (limit === 0) return null;

  // Consecutive failures, not counting this attempt, which hasn't finished yet.
  const kinds = state.sql.all<{ completion_kind: string | null }>(
    `SELECT completion_kind FROM executions
     WHERE run_id = ? AND step = ? AND attempt < ? ORDER BY attempt DESC`,
    key.runId,
    key.step,
    key.attempt,
  );
  let failures = 0;
  for (const { completion_kind } of kinds) {
    if (!FAILURE_KINDS.has(completion_kind ?? "")) break;
    failures++;
  }
  if (limit !== null && failures >= limit) return null;

  const fraction =
    limit === null ? Math.random() : failures / Math.max(limit - 1, 1);
  // Times are whole milliseconds, and a point between the two bounds needn't be.
  const delay = Math.round(backoffMinMs + fraction * (backoffMaxMs - backoffMinMs));
  return successor(state, key, "retry", state.now() + delay);
}

// Records an execution's result, once. Whether it's finished comes separately,
// when the worker lets go of it: its streams, say, may still be draining.
export function recordResult(state: State, id: string, result: Stored): void {
  const key = executionKey(state, id);
  if (!key) return;
  const existing = state.sql.get<{ result: string | null }>(
    "SELECT result FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  if (!existing || existing.result !== null) return;

  const retryable =
    result["type"] === "error"
      ? result["retryable"] !== false
      : ["abandoned", "crashed", "timeout"].includes(result["type"] as string);
  const options = JSON.parse(loadStep(state, key).options) as StepOptions;
  if (options.recurrent && result["type"] === "value" && isNullValue(result["value"] as Stored)) {
    return recur(state, key, options);
  }
  const retry = retryAttempt(state, key, options, retryable);
  const stored = retryable ? { ...result, retry } : result;
  state.sql.run(
    `UPDATE executions SET result = ?, result_at = ?, successor = COALESCE(?, successor)
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    JSON.stringify({ createdBy: null, ...stored }),
    state.now(),
    retry,
    key.runId,
    key.step,
    key.attempt,
  );
  touch(state, key);
  if (retry === null) resolved(state, id);
}

// Returning nothing is how a recurrent step asks to go again. Like any other
// finish, the worker keeps its slot until it says it's let go.
function recur(state: State, key: Key, { delayMs }: StepOptions): void {
  const attempt = successor(state, key, "recurrence", delayMs ? state.now() + delayMs : null);
  state.sql.run(
    `UPDATE executions SET result = ?, result_at = ?, successor = ?
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    JSON.stringify({ type: "recurred", createdBy: null, successor: attempt }),
    state.now(),
    attempt,
    key.runId,
    key.step,
    key.attempt,
  );
  finish(state, key, "recurred");
  touch(state, key);
}

export function complete(state: State, id: string, fallback: Stored): void {
  const key = executionKey(state, id);
  if (!key) return;
  recordResult(state, id, fallback);
  const row = state.sql.get<{ result: string }>(
    "SELECT result FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  )!;
  const { type } = JSON.parse(row.result) as { type: string };
  finish(state, key, COMPLETION_KINDS[type] ?? type);
  // Nothing will answer them now, and a suspense timing out would start an
  // attempt the step doesn't need.
  releaseFrom(state, id);
  for (const session of state.sessions.values()) {
    if (!session.running.delete(id)) continue;
    // Nothing left to vouch for, so no reason for the timer to go off: setting it
    // is a write, and its firing a wake.
    if (session.running.size === 0) {
      session.checkAt = null;
      idled(state, session);
    }
    state.touchSession(session);
    session.ordinals.delete(id);
  }
  touch(state, key);
}

// The execution or input has a final answer: tell whoever was waiting for it.
export function resolved(state: State, id: string): void {
  for (const waiter of [...(state.waiting.get(id) ?? [])]) {
    const result = outcome(state, id);
    if (!result) continue;
    release(state, waiter);
    if (waiter.cancelRemaining) state.losers.push(...waiter.handles);
    const session = state.sessions.get(waiter.sessionId);
    if (session?.conn) {
      state.send(session.conn, [
        2,
        waiter.requestId,
        { winner: waiter.handles.indexOf(id), ...result },
      ]);
    }
  }

  const gated = state.sql.all<{
    run_id: number;
    step: number;
    attempt: number;
    any_of: number;
  }>("SELECT run_id, step, attempt, any_of FROM execution_waits WHERE dependency = ?", id);
  for (const wait of gated) {
    if (wait.any_of === HANDOFF_WAIT) {
      settle(state, wait, id);
      continue;
    }
    if (wait.any_of) {
      const others = state.sql.all<{ dependency: string }>(
        `SELECT dependency FROM execution_waits
         WHERE run_id = ? AND step = ? AND attempt = ? AND any_of = 1 AND dependency != ?`,
        wait.run_id,
        wait.step,
        wait.attempt,
        id,
      );
      state.sql.run(
        `DELETE FROM execution_waits
         WHERE run_id = ? AND step = ? AND attempt = ? AND any_of = 1`,
        wait.run_id,
        wait.step,
        wait.attempt,
      );
      waitsDropped(state, others.map((o) => o.dependency));
    } else {
      state.sql.run(
        `DELETE FROM execution_waits
         WHERE run_id = ? AND step = ? AND attempt = ? AND dependency = ?`,
        wait.run_id,
        wait.step,
        wait.attempt,
        id,
      );
    }
    const remaining = state.sql.get(
      `SELECT 1 AS found FROM execution_waits WHERE run_id = ? AND step = ? AND attempt = ?`,
      wait.run_id,
      wait.step,
      wait.attempt,
    );
    if (!remaining) ungate(state, wait);
    touchWaiting(state, wait);
  }
}

function touchWaiting(
  state: State,
  { run_id, step }: { run_id: number; step: number },
): void {
  const run = state.sql.get<{ external_id: string }>(
    "SELECT external_id FROM runs WHERE id = ?",
    run_id,
  )!;
  state.touchStep(run.external_id, step);
}

function ungate(
  state: State,
  { run_id, step, attempt }: { run_id: number; step: number; attempt: number },
): void {
  const row = state.sql.get<
    StepRow & {
      external_id: string;
      workspace_id: number;
      execute_after: number | null;
      created_at: number;
    }
  >(
    `SELECT s.module, s.target, s.type, s.parent_step, s.arguments, s.options,
       r.external_id, e.workspace_id, e.execute_after, e.created_at
     FROM executions e
     JOIN runs r ON r.id = e.run_id
     JOIN steps s ON s.run_id = e.run_id AND s.number = e.step
     WHERE e.run_id = ? AND e.step = ? AND e.attempt = ?`,
    run_id,
    step,
    attempt,
  )!;
  admit(
    state,
    queuedFrom(
      { runId: run_id, run: row.external_id, step },
      attempt,
      row.workspace_id,
      row,
      row.execute_after,
      row.created_at,
    ),
  );
}

// What `select` reports for an execution, following retries to the attempt that
// has the answer. Null while there isn't one, which is never so for an archived
// run's, as it's settled: either it's read from the bundle, or, without that,
// it's not found. Either way it never holds anything back.
export function outcome(state: State, id: string): Stored | null {
  if (isInputId(id)) return inputOutcome(state, id);
  if (isStreamWait(id)) return waitOutcome(state, id);
  if (isCatalogWait(id)) return catalogOutcome(state, id);
  if (!resultRow(state, id)) return { status: "not_found" };
  const result = finalResult(state, id);
  if (!result) return null;
  switch (result["type"]) {
    case "value":
      return { status: "ok", value: wireValue(result["value"] as Stored) };
    case "error": {
      const error = result["error"] as Stored;
      return { status: "error", error: { type: error["type"]!, message: error["message"]! } };
    }
    default:
      return { status: result["type"] as string };
  }
}

// How an execution ended, once it's certain, following whatever took over from it.
export function finalResult(state: State, id: string): Stored | null {
  const row = resultRow(state, id);
  if (!row) return null;
  if (row.successor !== null) return finalResult(state, attemptOf(id, row.successor));
  if (!row.result) return null;
  const result = JSON.parse(row.result) as Stored;
  return HANDOFFS.has(result["type"] as string) ? (result["result"] as Stored | null) : result;
}

// How a run ended, which is how the last attempt at its first step did: a step
// that's run again replaces what came of it before, though nothing leads
// there from the attempt it replaced. Null while that attempt is under way.
// Only attempts in the run's own workspace count, as a re-run in one that
// inherits from it is that workspace's alone.
export function runResult(state: State, runId: number, run: string): Stored | null {
  const { attempt } = state.sql.get<{ attempt: number | null }>(
    `SELECT MAX(e.attempt) AS attempt FROM executions e JOIN runs r ON r.id = e.run_id
     WHERE e.run_id = ? AND e.step = 1
       AND (r.workspace_id IS NULL OR e.workspace_id = r.workspace_id)`,
    runId,
  )!;
  return attempt === null ? null : finalResult(state, `${run}:1:${attempt}`);
}

// Follows retries forward: a handle may name an attempt that's been replaced.
export function latest(state: State, id: string): string {
  if (isInputId(id) || isStreamWait(id) || isCatalogWait(id)) return id;
  const row = resultRow(state, id);
  return row?.successor != null ? latest(state, attemptOf(id, row.successor)) : id;
}

export function park(state: State, waiter: Waiter): void {
  state.sql.run(
    `INSERT INTO parked_calls
       (session_id, request_id, source, handles, expires_at, suspend, cancel_remaining)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
    waiter.sessionId,
    waiter.requestId,
    waiter.from,
    JSON.stringify(waiter.handles),
    waiter.expiresAt,
    waiter.suspend ? 1 : 0,
    waiter.cancelRemaining ? 1 : 0,
  );
  index(state, waiter);
}

export function index(state: State, waiter: Waiter): void {
  for (const id of waiter.handles) {
    let waiters = state.waiting.get(id);
    if (!waiters) state.waiting.set(id, (waiters = new Set()));
    waiters.add(waiter);
    indexCatalogWait(state, id);
    const wait = parseWait(id);
    if (!wait) continue;
    let ids = state.streamWaiting.get(wait.stream);
    if (!ids) state.streamWaiting.set(wait.stream, (ids = new Set()));
    ids.add(id);
  }
  if (waiter.expiresAt !== null) state.timed.add(waiter);
  let calls = state.callers.get(waiter.from);
  if (!calls) state.callers.set(waiter.from, (calls = new Set()));
  calls.add(waiter);
}

export function release(state: State, waiter: Waiter): void {
  for (const id of waiter.handles) {
    const waiters = state.waiting.get(id);
    waiters?.delete(waiter);
    if (waiters?.size !== 0) continue;
    state.waiting.delete(id);
    unindexCatalogWait(state, id);
    const wait = parseWait(id);
    const ids = wait && state.streamWaiting.get(wait.stream);
    ids?.delete(id);
    if (wait && ids?.size === 0) state.streamWaiting.delete(wait.stream);
  }
  state.timed.delete(waiter);
  forget(state, waiter);
  state.sql.run(
    "DELETE FROM parked_calls WHERE session_id = ? AND request_id = ?",
    waiter.sessionId,
    waiter.requestId,
  );
}

function forget(state: State, waiter: Waiter): void {
  const calls = state.callers.get(waiter.from);
  calls?.delete(waiter);
  if (calls?.size === 0) state.callers.delete(waiter.from);
}

// Calls made on behalf of an execution that's no longer running.
function releaseFrom(state: State, id: string): void {
  for (const waiter of [...(state.callers.get(id) ?? [])]) release(state, waiter);
}

export function expireWaiter(state: State, waiter: Waiter): void {
  const session = state.sessions.get(waiter.sessionId);
  release(state, waiter);
  if (session?.conn) state.send(session.conn, [2, waiter.requestId, null]);
  if (waiter.suspend) suspend(state, waiter.from, null, waiter.handles, true);
}

// Ends this attempt, with its successor held until its time or its dependencies.
export function suspend(
  state: State,
  id: string,
  executeAfter: number | null,
  dependencies: string[],
  anyOf: boolean,
): void {
  const key = executionKey(state, id);
  if (!key) return;
  // One that's already ended, cancelled say, has nothing left to resume.
  const row = state.sql.get<{ result: string | null }>(
    "SELECT result FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  if (row?.result !== null) return abort(state, id);
  const attempt = successor(state, key, "resume", executeAfter, dependencies, anyOf);
  for (const dependency of dependencies) {
    recordWaitDependency(state, { ...key, attempt }, dependency);
  }
  state.sql.run(
    `UPDATE executions SET result = ?, result_at = ?, successor = ?
     WHERE run_id = ? AND step = ? AND attempt = ? AND result IS NULL`,
    JSON.stringify({ type: "suspended", createdBy: null, successor: attempt }),
    state.now(),
    attempt,
    key.runId,
    key.step,
    key.attempt,
  );
  finish(state, key, "suspended");
  abort(state, id);
  touch(state, key);
}

type StreamScope = "step" | "produced";

// What finishing does to streams: it ends the step's, unless it suspended, as
// the attempt that resumes it carries on with them. A success with one of its
// own still open died draining it, and one with a stream that errored or timed
// out doesn't count as a plain success.
function endWith(
  state: State,
  key: Key,
  kind: string,
  scope: StreamScope,
  row: { workspace_id: number; result: string | null },
): string {
  dropSubscriptions(state, executionId(key));
  if (kind === "suspended") return kind;
  const retry = () => {
    const options = JSON.parse(loadStep(state, key).options) as StepOptions;
    const attempt = retryAttempt(state, key, options, true);
    if (attempt === null) return;
    state.sql.run(
      "UPDATE executions SET successor = ? WHERE run_id = ? AND step = ? AND attempt = ?",
      attempt,
      key.runId,
      key.step,
      key.attempt,
    );
  };
  if (kind === "succeeded" && producing(state, key)) {
    kind = "crashed";
    retry();
  }
  const result = row.result ? (JSON.parse(row.result) as Stored) : null;
  const error = kind === "errored" ? ((result?.["error"] as Stored | undefined) ?? null) : null;
  const reason = kind === "succeeded" ? "complete" : kind;
  endStreams(state, key, row.workspace_id, reason, error, scope === "produced");
  if (kind !== "succeeded") return kind;
  const { errored, timedOut } = closures(state, key);
  if (errored) {
    retry();
    return "stream_errored";
  }
  return timedOut ? "stream_timeout" : kind;
}

// Takes away whatever an execution was held back for.
function dropWaits(state: State, key: { runId: number; step: number; attempt: number }): void {
  const dropped = state.sql.all<{ dependency: string }>(
    "SELECT dependency FROM execution_waits WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  if (dropped.length === 0) return;
  state.sql.run(
    "DELETE FROM execution_waits WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  waitsDropped(state, dropped.map((d) => d.dependency));
}

// Only an execution that was still unfinished has anything to remember, so a late
// report from a worker, for one that's been cancelled, can't populate the cache.
function finish(state: State, key: Key, kind: string, streams: StreamScope = "step"): void {
  const current = state.sql.get<{
    completed_at: number | null;
    workspace_id: number;
    result: string | null;
  }>(
    `SELECT completed_at, workspace_id, result FROM executions
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    key.runId,
    key.step,
    key.attempt,
  );
  if (current?.completed_at === null) kind = endWith(state, key, kind, streams, current);
  state.sql.run(
    `UPDATE executions SET completion_kind = ?, completed_at = ?
     WHERE run_id = ? AND step = ? AND attempt = ? AND completed_at IS NULL`,
    kind,
    state.now(),
    key.runId,
    key.step,
    key.attempt,
  );
  touchDependedInputs(state, key);
  const id = executionId(key);
  relinquish(state, id);
  const record = untrack(state, id);
  if (kind !== "succeeded" || record?.cacheKey === undefined) return;
  const row = state.sql.get<{ result: string; result_at: number }>(
    "SELECT result, result_at FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  )!;
  storeCacheEntry(state, id, record, row.result, row.result_at);
}

export function recordDependency(state: State, key: Key, dependency: string, detail: Json): void {
  state.sql.run(
    `INSERT INTO execution_dependencies (run_id, step, attempt, dependency, detail)
     VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
    key.runId,
    key.step,
    key.attempt,
    dependency,
    JSON.stringify(detail),
  );
  touch(state, key);
}

// Something waited on, whatever kind it is.
export function recordWaitDependency(state: State, key: Key, id: string): void {
  const wait = parseWait(id);
  if (wait) return recordStreamDependency(state, key, wait.stream);
  if (isCatalogWait(id)) return recordCatalogWait(state, key, id);
  if (!isInputId(id)) return recordResultDependency(state, key, id);
  const input = readInput(state, id);
  if (input) recordInputDependency(state, key, input);
}

export function recordResultDependency(state: State, key: Key, id: string): void {
  const execution = reference(state, id);
  if (execution) recordDependency(state, key, id, { type: "result", execution: { ...execution } });
}

// Tells the worker to stop. It keeps its slot until it says it has.
export function abort(state: State, id: string): void {
  releaseFrom(state, id);
  for (const session of state.sessions.values()) {
    if (session.running.has(id) && session.conn) state.command(session.conn, "abort", [id]);
  }
}

// A worker that's reconnected missed whatever it was told while it was away,
// so that's worked out again from what's stored: to stop what's finished, and
// what the streams it's producing are owed.
export function redeliver(state: State, session: Session): void {
  for (const id of session.running.keys()) {
    const key = executionKey(state, id);
    if (!key) continue;
    const row = state.sql.get<{ completed_at: number | null }>(
      "SELECT completed_at FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
      key.runId,
      key.step,
      key.attempt,
    );
    if (row?.completed_at != null) state.command(session.conn!, "abort", [id]);
    else producerResumed(state, key);
  }
}

// Runs a step again in a workspace, which has to be the one its parent ran in, or
// one that inherits from it. Whatever's live of it there makes way.
export function rerun(
  state: State,
  stepId: string,
  workspaceId: number,
): { executionId: string; attempt: number } | "not_found" | "workspace_invalid" {
  const [run, number] = stepId.split(":");
  const row = state.sql.get<{ id: number }>(
    "SELECT id FROM runs WHERE external_id = ? AND archived IS NULL",
    run!,
  );
  if (!row) return "not_found";
  const key = { runId: row.id, run: run!, step: Number(number), attempt: 1 };
  const step = state.sql.get<{ parent_step: number | null; parent_attempt: number | null }>(
    "SELECT parent_step, parent_attempt FROM steps WHERE run_id = ? AND number = ?",
    key.runId,
    key.step,
  );
  if (!step) return "not_found";
  const base = workspaceOf(state, {
    ...key,
    step: step.parent_step ?? key.step,
    attempt: step.parent_attempt ?? 1,
  });
  if (!state.chain(workspaceId).includes(base.id)) return "workspace_invalid";

  const live = state.sql.all<{ attempt: number }>(
    `SELECT attempt FROM executions
     WHERE run_id = ? AND step = ? AND workspace_id = ? AND completed_at IS NULL`,
    key.runId,
    key.step,
    workspaceId,
  );
  for (const { attempt } of live) {
    cancel(state, executionId({ ...key, attempt }), undefined, "produced");
  }
  const { attempt } = state.sql.get<{ attempt: number }>(
    "SELECT MAX(attempt) AS attempt FROM executions WHERE run_id = ? AND step = ?",
    key.runId,
    key.step,
  )!;
  const next = successor(state, { ...key, attempt }, "rerun", null, [], false, workspaceId);
  touch(state, key);
  return { executionId: executionId(key, next), attempt: next };
}

// Where an execution's work is really happening: a step that spawned a run has
// nothing of its own to stop.
function activeExecution(state: State, id: string): string {
  const current = latest(state, id);
  const key = executionKey(state, current);
  const row =
    key &&
    state.sql.get<{ result: string | null }>(
      "SELECT result FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
      key.runId,
      key.step,
      key.attempt,
    );
  if (!row?.result) return current;
  const result = JSON.parse(row.result) as Stored;
  if (result["type"] !== "spawned") return current;
  const execution = result["execution"] as unknown as ExecutionRef;
  return activeExecution(state, execution.executionId);
}

// Cancels an execution and everything under it that hasn't finished, within one
// workspace: a re-run in another carries on.
// A re-run cancels what's live of the step with `streams` as "produced", so that
// the streams it doesn't end are there for the new attempt to carry on.
export function cancel(
  state: State,
  id: string,
  workspaceId?: number,
  streams: StreamScope = "step",
): void {
  const key = executionKey(state, activeExecution(state, id));
  if (!key) return;
  const row = state.sql.get<{ completed_at: number | null; workspace_id: number }>(
    `SELECT completed_at, workspace_id FROM executions
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    key.runId,
    key.step,
    key.attempt,
  );
  if (!row) return;
  if (row.completed_at === null) {
    const current = executionId(key);
    state.dequeue(key.runId, key.run, key.step, key.attempt);
    dropWaits(state, key);
    state.sql.run(
      `UPDATE executions SET result = COALESCE(result, ?), result_at = COALESCE(result_at, ?)
       WHERE run_id = ? AND step = ? AND attempt = ?`,
      JSON.stringify({ type: "cancelled", createdBy: state.actor }),
      state.now(),
      key.runId,
      key.step,
      key.attempt,
    );
    finish(state, key, "cancelled", streams);
    abort(state, current);
    touch(state, key);
    resolved(state, current);
  }
  cancelDescendants(state, key, workspaceId ?? row.workspace_id);
}

export function cancelDescendants(
  state: State,
  key: Key,
  workspaceId = workspaceOf(state, key).id,
): void {
  const children = state.sql.all<{ number: number }>(
    "SELECT number FROM steps WHERE run_id = ? AND parent_step = ? AND parent_attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  for (const { number } of children) {
    const child = state.sql.get<{ attempt: number; workspace_id: number }>(
      `SELECT attempt, workspace_id FROM executions
       WHERE run_id = ? AND step = ? ORDER BY attempt DESC LIMIT 1`,
      key.runId,
      number,
    )!;
    if (child.workspace_id === workspaceId) {
      cancel(state, `${key.run}:${number}:${child.attempt}`, workspaceId);
    }
  }
}

// The session is gone, and what it was running with it.
export function abandon(state: State, session: Session): void {
  for (const id of [...session.running.keys()]) complete(state, id, { type: "abandoned" });
}

