// Matching what's ready to run with the workers that can run it.

import { resolvePin } from "./catalog.ts";
import { startingCheckpoints } from "./checkpoints.ts";
import { assigned, cappedTimeoutMs, poolsGate, workerTakes } from "./fleet.ts";
import { hold, holdBack } from "./limits.ts";
import { started } from "./reuse.ts";
import type { Queued, Session, State, StreamsConfig, Tags } from "./state.ts";
import { canMeet } from "./tags.ts";
import type { Json } from "./topics.ts";
import { targetKey } from "./state.ts";
import { hourOf } from "./usage.ts";
import type { Stored } from "./values.ts";
import { wireValue } from "./values.ts";

// Requirements are met by what a session provides or accepts, and a session that
// accepts a tag takes only work that asks for it.
function canRun(session: Session, requires: Tags): boolean {
  return canMeet(session.provides, session.accepts, requires);
}

export function sessionFor(state: State, queued: Queued): Session | null {
  if (!state.gives(queued.workspaceId)) return null;
  const key = targetKey(queued.workspaceId, queued.module, queued.target);
  const requires = queued.options.effectiveRequires ?? {};
  const now = state.now();
  let best: Session | null = null;
  for (const session of state.sessions.values()) {
    if (session.conn === null || session.draining) continue;
    if (!session.targets.has(key)) continue;
    const full = session.concurrency > 0 && session.running.size >= session.concurrency;
    if (full || !canRun(session, requires)) continue;
    if (!workerTakes(state, session, queued, now)) continue;
    if (!best || session.running.size < best.running.size) best = session;
  }
  return best;
}

// What an execution that's ready to run is waiting on, where that's a worker:
// why none is taking it (see `poolsGate`). Null where one could, which is only
// so until it's given to it.
export function workersGate(
  state: State,
  queued: Pick<Queued, "workspaceId" | "module" | "target" | "options">,
): Json | null {
  if (!state.gives(queued.workspaceId)) return null;
  const key = targetKey(queued.workspaceId, queued.module, queued.target);
  const requires = queued.options.effectiveRequires ?? {};
  const now = state.now();
  let busy = false;
  for (const session of state.sessions.values()) {
    if (session.conn === null || session.draining) continue;
    if (!session.targets.has(key) || !canRun(session, requires)) continue;
    if (!workerTakes(state, session, queued, now)) continue;
    if (session.concurrency > 0 && session.running.size >= session.concurrency) busy = true;
    else return null;
  }
  return poolsGate(state, queued, busy, now);
}

// Limits are checked before a worker is looked for, so that what's held back by
// one never takes a worker's slot.
export function assign(state: State): void {
  // On hold, nothing's let in under a limit either, to keep a place it can't use.
  if (state.hold) return;
  for (const [key, queue] of state.queues) {
    while (queue.length > 0) {
      const head = queue[0]!;
      if (holdBack(state, head)) {
        queue.shift();
        continue;
      }
      const session = sessionFor(state, head);
      if (!session) {
        if (!assignShorter(state, queue)) break;
        continue;
      }
      assignTo(state, queue.shift()!, session);
    }
    if (queue.length === 0) state.queues.delete(key);
  }
}

// Everything in a queue can run in the same places, except that a pool can
// keep executions with long timeouts off its workers. So one with a shorter
// timeout than the head, or none, may find a worker the head didn't. True if
// one was assigned.
function assignShorter(state: State, queue: Queued[]): boolean {
  const limit = queue[0]!.options.timeoutMs;
  if (!limit) return false;
  for (let index = 1; index < queue.length; index++) {
    const queued = queue[index]!;
    const timeout = queued.options.timeoutMs;
    if (timeout && timeout >= limit) continue;
    if (holdBack(state, queued)) {
      queue.splice(index, 1);
      return true;
    }
    const session = sessionFor(state, queued);
    if (!session) return false;
    queue.splice(index, 1);
    assignTo(state, queued, session);
    return true;
  }
  return false;
}

function assignTo(state: State, queued: Queued, session: Session): void {
  const { runExternalId, step, attempt } = queued;
  const now = state.now();
  // The catalog it reads is fixed now, for its whole life.
  const pin = resolvePin(state, { runId: queued.runId, run: runExternalId, step, attempt });
  session.executions++;
  state.used++;
  state.sql.run(
    `UPDATE executions SET session_id = ?, assigned_at = ?, catalog_sequence = ?, ordinal = ?
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    session.id,
    now,
    pin,
    session.executions,
    queued.runId,
    step,
    attempt,
  );
  const id = `${runExternalId}:${step}:${attempt}`;
  started(state, id);
  hold(state, queued);
  session.running.set(id, false);
  session.ordinals.set(id, session.executions);
  assigned(state, session);
  state.touchSession(session);
  if (session.checkAt === null) {
    session.lastSeenAt = now;
    session.checkAt = now + LIVENESS_TIMEOUT_MS;
    // A worker that runs one thing at a time starts work from idle every time, so
    // this is only written when what's stored has gone stale, not per execution.
    // Stale by up to half the timeout is safe: a worker that's busy heartbeats far
    // more often than that, so it's heard from again before a check could fail.
    if (now - session.seenWrittenAt > LIVENESS_TIMEOUT_MS / 2) writeSeen(state, session, now);
  }
  const workspace = state.sql.get<{ external_id: string }>(
    "SELECT external_id FROM workspaces WHERE id = ?",
    queued.workspaceId,
  )!;
  state.topics.touch(`workspaces/${workspace.external_id}/executions`, String(hourOf(now)));
  state.command(session.conn!, "execute", [
    id,
    queued.module,
    queued.target,
    (JSON.parse(queued.arguments) as Stored[]).map(wireValue),
    runExternalId,
    workspace.external_id,
    cappedTimeoutMs(state, session, queued.options.timeoutMs ?? 0, now),
    streamsWire(queued.options.streams),
    startingCheckpoints(
      state,
      { runId: queued.runId, run: runExternalId, step, attempt },
      queued.workspaceId,
    ),
  ]);
  state.touchStep(runExternalId, step);
}

function streamsWire(streams: StreamsConfig | undefined): Json {
  if (!streams) return null;
  return streams.timeoutMs === null
    ? { buffer: streams.buffer }
    : { buffer: streams.buffer, timeout_ms: streams.timeoutMs };
}

export function writeSeen(state: State, session: Session, at: number): void {
  state.sql.run(
    "UPDATE sessions SET seen_at = ?, executions = ? WHERE id = ?",
    at,
    session.executions,
    session.id,
  );
  session.seenWrittenAt = at;
}

// How long a worker with something running can stay silent. It heartbeats every
// 5s while it has work. A socket can't be relied on to report this: one whose
// client vanishes without closing stays open, and nothing tells the engine.
export const LIVENESS_TIMEOUT_MS = 30_000;

// Long enough for an execution sent to a worker to have reached it, and so to
// be in any heartbeat it sends after that.
export const REPORT_GRACE_MS = 10_000;
