// What can only be worked out once every run is across, read back from the
// engine's own rows: what handed-off results resolve to, the cache, and how
// work that was under way picks up again.

import { HANDOFF_WAIT } from "@coflux/core";
import type { NodeSql } from "../sql.ts";
import type { Epoch, Obj } from "./epoch.ts";
import type { Handoff, Unfinished } from "./runs.ts";

const HANDOFFS = new Set(["deferred", "cached", "spawned"]);

interface Found {
  result: string | null;
  successor: number | null;
}

function row(sql: NodeSql, id: string): Found | undefined {
  const [run, step, attempt] = id.split(":");
  return sql.get<Found>(
    `SELECT e.result, e.successor FROM executions e JOIN runs r ON r.id = e.run_id
     WHERE r.external_id = ? AND e.step = ? AND e.attempt = ?`,
    run!,
    Number(step),
    Number(attempt),
  );
}

const attemptOf = (id: string, attempt: number) => id.replace(/:\d+$/, `:${attempt}`);

function latest(sql: NodeSql, id: string): string {
  const found = row(sql, id);
  return found?.successor != null ? latest(sql, attemptOf(id, found.successor)) : id;
}

// As the engine's `finalResult`: undefined for an execution that isn't there,
// and null for one that hasn't finished.
function finalResult(sql: NodeSql, id: string): Obj | null | undefined {
  const found = row(sql, id);
  if (!found) return undefined;
  if (found.successor !== null) return finalResult(sql, attemptOf(id, found.successor));
  if (!found.result) return null;
  const result = JSON.parse(found.result) as Obj;
  return HANDOFFS.has(result["type"] as string) ? ((result["result"] as Obj | null) ?? null) : result;
}

function setInner(sql: NodeSql, handoff: Handoff, inner: Obj): void {
  const { key } = handoff;
  const current = sql.get<{ result: string }>(
    "SELECT result FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  )!;
  sql.run(
    "UPDATE executions SET result = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify({ ...(JSON.parse(current.result) as Obj), result: inner }),
    key.runId,
    key.step,
    key.attempt,
  );
}

// A handoff shows the result of what it handed off to, which may itself be a
// handoff, so this goes round until nothing more resolves. What's left is
// returned: what it's waiting on may not be across yet.
export function resolveHandoffs(sql: NodeSql, handoffs: Handoff[]): Handoff[] {
  let pending = handoffs;
  for (let progress = true; progress && pending.length > 0; ) {
    progress = false;
    pending = pending.filter((handoff) => {
      const inner = finalResult(sql, handoff.target);
      if (!inner) return true;
      setInner(sql, handoff, inner);
      progress = true;
      return false;
    });
  }
  return pending;
}

// Once every run is in: what's still unresolved waits, as it would in the
// engine, unless what it handed off to didn't come across, in which case it
// keeps what Elixir had it as.
export function settleHandoffs(sql: NodeSql, handoffs: Handoff[]): void {
  for (const handoff of resolveHandoffs(sql, handoffs)) {
    const inner = finalResult(sql, handoff.target);
    if (inner === undefined) {
      const known = handoff.known();
      if (known) setInner(sql, handoff, known);
      continue;
    }
    const { key } = handoff;
    sql.run(
      `INSERT INTO execution_waits (run_id, step, attempt, dependency, any_of)
       VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
      key.runId,
      key.step,
      key.attempt,
      latest(sql, handoff.target),
      HANDOFF_WAIT,
    );
  }
}

// Each cacheable step's latest success, per key and workspace, as the engine
// writes one when a cacheable step succeeds: in order, so a later one replaces
// an earlier one. In SQL, as there can be any number of them.
export function storeCache(sql: NodeSql): number {
  sql.run(
    `INSERT INTO cache_entries (cache_key, workspace_id, execution, module, target, result,
       created_at)
     SELECT json_extract(s.options, '$.cacheKey'), e.workspace_id,
       r.external_id || ':' || e.step || ':' || e.attempt, s.module, s.target, e.result,
       e.result_at
     FROM executions e
     JOIN steps s ON s.run_id = e.run_id AND s.number = e.step
     JOIN runs r ON r.id = e.run_id
     WHERE e.completion_kind = 'succeeded' AND json_extract(s.options, '$.cacheKey') IS NOT NULL
     ORDER BY e.result_at
     ON CONFLICT (cache_key, workspace_id) DO UPDATE SET
       execution = excluded.execution, module = excluded.module, target = excluded.target,
       result = excluded.result, created_at = excluded.created_at`,
  );
  return sql.get<{ count: number }>("SELECT COUNT(*) AS count FROM cache_entries")!.count;
}

const INPUT = /^(.+)\/i(\d+)$/;
const STREAM = /^([^:]+):(\d+)_(\d+)@(\d+)$/;
const CATALOG = /^(.+)@(\d+)\+(\d+)$/;

// The workspace and those it's based on, nearest first.
function chain(sql: NodeSql, id: number): number[] {
  const ids: number[] = [];
  for (let at: number | null = id; at !== null && !ids.includes(at); ) {
    ids.push(at);
    at =
      sql.get<{ base_id: number | null }>(
        "SELECT base_id FROM workspace_versions WHERE workspace_id = ? ORDER BY version DESC LIMIT 1",
        at,
      )?.base_id ?? null;
  }
  return ids;
}

// Whether what an execution was waiting on has happened, as the engine would
// say on being asked. Something that isn't there counts, as it does there.
function answered(sql: NodeSql, id: string): boolean {
  const input = INPUT.exec(id);
  if (input) {
    const found = sql.get<{ response: string | null }>(
      `SELECT i.response FROM inputs i JOIN runs r ON r.id = i.run_id
       WHERE r.external_id = ? AND i.number = ?`,
      input[1]!,
      Number(input[2]),
    );
    return !found || found.response !== null;
  }
  const stream = STREAM.exec(id);
  if (stream) {
    const [, run, step, idx, sequence] = stream;
    const found = sql.get<{ closed_at: number | null; head: number | null }>(
      `SELECT st.closed_at,
         (SELECT MAX(sequence) FROM stream_items i
          WHERE i.run_id = st.run_id AND i.step = st.step AND i.idx = st.idx) AS head
       FROM streams st JOIN runs r ON r.id = st.run_id
       WHERE r.external_id = ? AND st.step = ? AND st.idx = ?`,
      run!,
      Number(step),
      Number(idx),
    );
    return !found || found.closed_at !== null || (found.head ?? -1) >= Number(sequence);
  }
  const catalog = CATALOG.exec(id);
  if (catalog) {
    const [, path, number, workspace] = catalog;
    const workspaces = chain(sql, Number(workspace));
    return !!sql.get(
      `SELECT 1 AS found FROM catalog_versions
       WHERE path = ? AND number > ? AND workspace_id IN (${workspaces.map(() => "?").join(", ")})`,
      path!,
      Number(number),
      ...workspaces,
    );
  }
  return finalResult(sql, latest(sql, id)) !== null;
}

// What an execution waits on is the latest attempt of an execution it's
// waiting for, as a retry takes the place of the attempt before it.
const waitId = (sql: NodeSql, id: string) =>
  INPUT.test(id) || STREAM.test(id) || CATALOG.test(id) ? id : latest(sql, id);

// Work that was under way. What a worker had is given a session as it was, but
// disconnected, so that it's abandoned when the session's reconnection timeout
// runs out, and retried if its step allows, as it would have been had the
// Elixir server restarted. What hadn't started waits for what it was waiting
// for before.
export function settleUnfinished(
  sql: NodeSql,
  unfinished: Unfinished[],
  workspaces: Map<string, number>,
  now: number,
): { assigned: number; waiting: number } {
  const sessions = new Map<Epoch, Map<number, number>>();
  let assigned = 0;
  let waiting = 0;
  const wait = (u: Unfinished, dependency: string, anyOf: number) =>
    sql.run(
      `INSERT INTO execution_waits (run_id, step, attempt, dependency, any_of)
       VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
      u.key.runId,
      u.key.step,
      u.key.attempt,
      dependency,
      anyOf,
    );
  for (const u of unfinished) {
    if (u.sessionId !== null) {
      let ids = sessions.get(u.epoch);
      if (!ids) sessions.set(u.epoch, (ids = new Map()));
      let sessionId = ids.get(u.sessionId);
      if (sessionId === undefined) {
        sessionId = copySession(sql, u.epoch, u.sessionId, workspaces, now);
        ids.set(u.sessionId, sessionId);
      }
      sql.run(
        "UPDATE executions SET session_id = ? WHERE run_id = ? AND step = ? AND attempt = ?",
        sessionId,
        u.key.runId,
        u.key.step,
        u.key.attempt,
      );
      assigned++;
      continue;
    }
    let gated = false;
    const step = sql.get<{ arguments: string; options: string }>(
      "SELECT arguments, options FROM steps WHERE run_id = ? AND number = ?",
      u.key.runId,
      u.key.step,
    )!;
    const waitFor = (JSON.parse(step.options) as { waitFor?: number[] }).waitFor ?? [];
    const args = JSON.parse(step.arguments) as Obj[];
    for (const index of waitFor) {
      for (const reference of (args[index]?.["references"] ?? []) as Obj[]) {
        if (reference["type"] !== "execution") continue;
        const dependency = latest(sql, reference["executionId"] as string);
        if (finalResult(sql, dependency) !== null) continue;
        wait(u, dependency, 0);
        gated = true;
      }
    }
    // Any of them: if one's already answered, there's nothing to wait for.
    if (u.waits.length > 0 && u.waits.every((id) => !answered(sql, id))) {
      for (const id of u.waits) wait(u, waitId(sql, id), 1);
      gated = true;
    }
    if (gated) waiting++;
  }
  return { assigned, waiting };
}

function copySession(
  sql: NodeSql,
  epoch: Epoch,
  id: number,
  workspaces: Map<string, number>,
  now: number,
): number {
  const db = epoch.db;
  const row = db.get<{
    external_id: string;
    workspace_id: number;
    provides_tag_set_id: number | null;
    accepts_tag_set_id: number | null;
    activation_timeout_ms: number | null;
    reconnection_timeout_ms: number | null;
    secret_hash: Uint8Array | null;
    created_at: number;
    activated_at: number | null;
  }>(
    `SELECT s.external_id, s.workspace_id, s.provides_tag_set_id,
       ${db.column("sessions", ["accepts_tag_set_id"])} AS accepts_tag_set_id,
       ${db.column("sessions", ["activation_timeout_ms", "activation_timeout"])} AS activation_timeout_ms,
       ${db.column("sessions", ["reconnection_timeout_ms", "reconnection_timeout"])} AS reconnection_timeout_ms,
       s.secret_hash, s.created_at, a.created_at AS activated_at
     FROM sessions s LEFT JOIN session_activations a ON a.session_id = s.id
     WHERE s.id = ?`,
    id,
  )!;
  return sql.get<{ id: number }>(
    `INSERT INTO sessions (external_id, secret_hash, workspace_id, provides, accepts,
       activation_timeout_ms, reconnection_timeout_ms, activated_at, disconnected_at, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`,
    row.external_id,
    row.secret_hash ? Buffer.from(row.secret_hash).toString("hex") : "",
    workspaces.get(epoch.workspace(row.workspace_id))!,
    JSON.stringify(epoch.tagSet(row.provides_tag_set_id)),
    JSON.stringify(epoch.tagSet(row.accepts_tag_set_id)),
    row.activation_timeout_ms ?? 600_000,
    row.reconnection_timeout_ms ?? 30_000,
    row.activated_at ?? now,
    now,
    row.created_at,
  )!.id;
}
