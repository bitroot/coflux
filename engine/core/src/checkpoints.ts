// Checkpoints: named values a step carries from one attempt to the next, across
// retries, suspensions, recurrences and re-runs.
//
// Each attempt that writes holds a complete snapshot, not a change, with null
// for a name it reset: so "reset everything" still counts as having written, and
// can't bring back what an earlier attempt held. An attempt that never wrote
// holds whatever it was handed. What an attempt is handed is the latest snapshot
// of an earlier attempt, from the nearest workspace in its chain that has one, so
// a re-run in a derived workspace reads its base's state but never changes it.
// Ordering by attempt rather than time is what makes a stale worker harmless: its
// writes land on its own, older attempt.

import type { Key } from "./lifecycle.ts";
import type { State } from "./state.ts";
import type { Json } from "./topics.ts";
import { type Stored, wireValue } from "./values.ts";

export type Snapshot = { [name: string]: Stored | null };

export interface AttemptCheckpoints {
  attempt: number;
  workspaceId: number;
  checkpoints: string | null;
}

// The snapshot an attempt is handed, from the attempts of its step. Null if no
// earlier attempt in the chain wrote anything.
export function inherited(
  attempts: AttemptCheckpoints[],
  chain: number[],
  attempt: number,
): Snapshot | null {
  for (const workspaceId of chain) {
    let latest: AttemptCheckpoints | undefined;
    for (const a of attempts) {
      if (a.workspaceId !== workspaceId || a.checkpoints === null || a.attempt >= attempt) continue;
      if (!latest || a.attempt > latest.attempt) latest = a;
    }
    if (latest) return JSON.parse(latest.checkpoints!) as Snapshot;
  }
  return null;
}

// Without the names that were reset.
export function values(snapshot: Snapshot | null): { [name: string]: Stored } {
  const result: { [name: string]: Stored } = {};
  for (const [name, value] of Object.entries(snapshot ?? {})) {
    if (value !== null) result[name] = value;
  }
  return result;
}

// What an attempt started from, and what it ended up holding.
export function transition(
  attempts: AttemptCheckpoints[],
  chain: number[],
  own: AttemptCheckpoints,
): Json {
  const before = values(inherited(attempts, chain, own.attempt));
  const after = own.checkpoints === null ? before : values(JSON.parse(own.checkpoints) as Snapshot);
  return { before, after };
}

// Only attempts that wrote are read, nearest workspace first, latest attempt
// first: the step's other attempts never need loading.
function load(state: State, key: Key, chain: number[]): Snapshot | null {
  for (const workspaceId of chain) {
    const row = state.sql.get<{ checkpoints: string }>(
      `SELECT checkpoints FROM executions
       WHERE run_id = ? AND step = ? AND attempt < ? AND workspace_id = ?
         AND checkpoints IS NOT NULL
       ORDER BY attempt DESC LIMIT 1`,
      key.runId,
      key.step,
      key.attempt,
      workspaceId,
    );
    if (row) return JSON.parse(row.checkpoints) as Snapshot;
  }
  return null;
}

// What an execution is sent when it starts, in the wire form of its arguments.
export function startingCheckpoints(state: State, key: Key, workspaceId: number): Json {
  const result: { [name: string]: Json } = {};
  for (const [name, value] of Object.entries(values(load(state, key, state.chain(workspaceId))))) {
    result[name] = wireValue(value);
  }
  return result;
}

// Applies a worker's update: resets, then sets, so a name in both ends up set.
// The first write takes on what the attempt was handed. A finished execution's
// state can't be read by anything any more, so writing to it is refused.
export function updateCheckpoints(
  state: State,
  key: Key,
  set: { [name: string]: Stored },
  reset: string[],
): "ok" | "completed" {
  const row = state.sql.get<{
    workspace_id: number;
    checkpoints: string | null;
    completed_at: number | null;
  }>(
    `SELECT workspace_id, checkpoints, completed_at FROM executions
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    key.runId,
    key.step,
    key.attempt,
  )!;
  if (row.completed_at !== null) return "completed";
  const snapshot: Snapshot =
    row.checkpoints !== null
      ? (JSON.parse(row.checkpoints) as Snapshot)
      : (load(state, key, state.chain(row.workspace_id)) ?? {});
  for (const name of reset) snapshot[name] = null;
  Object.assign(snapshot, set);
  state.sql.run(
    "UPDATE executions SET checkpoints = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify(snapshot),
    key.runId,
    key.step,
    key.attempt,
  );
  state.touchStep(key.run, key.step);
  return "ok";
}
