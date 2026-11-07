// Getting a result without running anything: from the cache, from an identical
// execution that's in flight, or by deferring to one that's still queued. Which
// unfinished executions can be reused is kept in memory, and rebuilt from the
// active executions on load.

import type { Queued, Reusable, State } from "./state.ts";
import type { Stored } from "./values.ts";
import { parseExecutionId } from "./values.ts";

export interface ExecutionRef {
  executionId: string;
  module: string | null;
  target: string | null;
}

const flightKey = (workspaceId: number, cacheKey: string) => `${workspaceId}\0${cacheKey}`;
const deferScope = (workspaceId: number, deferKey: string) => `${workspaceId}\0${deferKey}`;

export function track(state: State, id: string, queued: Queued, createdAt: number): void {
  const { cacheKey, deferKey } = queued.options;
  if (cacheKey === undefined && deferKey === undefined) return;
  state.reusable.set(id, {
    workspaceId: queued.workspaceId,
    module: queued.module,
    target: queued.target,
    cacheKey,
    deferKey,
    executeAfter: queued.executeAfter,
    createdAt,
  });
  if (cacheKey === undefined) return;
  const key = flightKey(queued.workspaceId, cacheKey);
  let flights = state.inFlight.get(key);
  if (!flights) state.inFlight.set(key, (flights = new Set()));
  flights.add(id);
}

// An execution that's been given to a worker can't be deferred to any more,
// though its result can still be waited for.
export function started(state: State, id: string): void {
  const record = state.reusable.get(id);
  if (record?.deferKey === undefined) return;
  const scope = deferScope(record.workspaceId, record.deferKey);
  if (state.deferrable.get(scope) === id) state.deferrable.delete(scope);
}

export function untrack(state: State, id: string): Reusable | undefined {
  const record = state.reusable.get(id);
  if (!record) return undefined;
  started(state, id);
  state.reusable.delete(id);
  if (record.cacheKey !== undefined) {
    const key = flightKey(record.workspaceId, record.cacheKey);
    const flights = state.inFlight.get(key);
    flights?.delete(id);
    if (flights?.size === 0) state.inFlight.delete(key);
  }
  return record;
}

// Whether `a` comes after `b` in the order queued work is considered in, in which
// the last of a defer key is the one that stays.
function after(a: Reusable, b: Reusable): boolean {
  if (a.executeAfter !== b.executeAfter) {
    if (a.executeAfter === null) return false;
    if (b.executeAfter === null) return true;
    return a.executeAfter > b.executeAfter;
  }
  return a.createdAt > b.createdAt;
}

// Enters a new execution among those sharing its defer key, returning which of
// them, if any, is deferred onto which.
export function contendDefer(
  state: State,
  id: string,
): { from: string; to: string } | null {
  const record = state.reusable.get(id);
  if (record?.deferKey === undefined) return null;
  const scope = deferScope(record.workspaceId, record.deferKey);
  const other = state.deferrable.get(scope);
  const held = other === undefined ? undefined : state.reusable.get(other);
  if (held && after(held, record)) return { from: id, to: other! };
  state.deferrable.set(scope, id);
  return held ? { from: other!, to: id } : null;
}

// Rebuilding: whichever of an unassigned key's executions comes last.
export function trackDeferrable(state: State, id: string): void {
  const record = state.reusable.get(id);
  if (record?.deferKey === undefined) return;
  const scope = deferScope(record.workspaceId, record.deferKey);
  const other = state.deferrable.get(scope);
  const held = other === undefined ? undefined : state.reusable.get(other);
  if (!held || !after(held, record)) state.deferrable.set(scope, id);
}

export interface CacheHit {
  execution: ExecutionRef;
  // Null while what it found is still running.
  result: Stored | null;
}

// A settled result if there is one, and otherwise an identical execution that
// hasn't finished, rather than running the same thing twice.
export function findCached(state: State, id: string, queued: Queued): CacheHit | null {
  const { cacheKey, cache } = queued.options;
  if (cacheKey === undefined || !cache) return null;
  const chain = state.chain(queued.workspaceId);
  const recordedAfter = cache.maxAgeMs == null ? 0 : state.now() - cache.maxAgeMs;
  const entry = state.sql.get<{
    execution: string;
    module: string;
    target: string;
    result: string;
  }>(
    `SELECT execution, module, target, result FROM cache_entries
     WHERE cache_key = ? AND workspace_id IN (${chain.map(() => "?").join(", ")})
       AND created_at >= ?
     ORDER BY created_at DESC LIMIT 1`,
    cacheKey,
    ...chain,
    recordedAfter,
  );
  if (entry) {
    return {
      execution: {
        executionId: entry.execution,
        module: entry.module,
        target: entry.target,
      },
      result: JSON.parse(entry.result) as Stored,
    };
  }

  const { run, step } = parseExecutionId(id);
  for (const workspaceId of chain) {
    const flights = [...(state.inFlight.get(flightKey(workspaceId, cacheKey)) ?? [])];
    for (const candidate of flights.reverse()) {
      const other = parseExecutionId(candidate);
      if (other.run === run && other.step === step) continue;
      const row = state.sql.get<{ result: string | null }>(
        `SELECT e.result FROM executions e JOIN runs r ON r.id = e.run_id
         WHERE r.external_id = ? AND e.step = ? AND e.attempt = ?`,
        other.run,
        other.step,
        other.attempt,
      );
      const type = row?.result ? (JSON.parse(row.result) as Stored)["type"] : null;
      if (type !== null && type !== "value") continue;
      const record = state.reusable.get(candidate)!;
      return {
        execution: {
          executionId: candidate,
          module: record.module,
          target: record.target,
        },
        result: null,
      };
    }
  }
  return null;
}

export function storeCacheEntry(
  state: State,
  id: string,
  record: Reusable,
  result: string,
  createdAt: number,
): void {
  state.sql.run(
    `INSERT INTO cache_entries (cache_key, workspace_id, execution, module, target,
       result, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT (cache_key, workspace_id) DO UPDATE SET
       execution = excluded.execution, module = excluded.module, target = excluded.target,
       result = excluded.result, created_at = excluded.created_at`,
    record.cacheKey!,
    record.workspaceId,
    id,
    record.module,
    record.target,
    result,
    createdAt,
  );
}
