// What a project did in a period: how much work it gave its workers, and how
// much was started in it. For the whole project, or for one of its workspaces.
//
// Everything is counted from rows that are there anyway, by when each thing
// happened. So counting a period again gives the same answer, and there's
// nothing to keep in step with them: no totals, and no place to have got to.
// What it can't count is what's no longer there: an archived run is still a
// run that was started, but its attempts have gone with its history.
//
// Attempts are counted by when they were assigned to a worker, and by why they
// were made. One that was never assigned (a cache hit, one deferred to another,
// one cancelled while it waited) isn't counted. Runs and sessions are counted
// by when they began.

import type { State } from "./state.ts";

// Why an attempt was made, which is stored with it, as its position here.
export const CAUSES = ["first", "retry", "rerun", "resume", "recurrence"] as const;

// - first: its step hadn't been attempted before.
// - retry: the last attempt failed, and the step's retries allowed another.
// - rerun: someone asked for the step to be run again.
// - resume: the last attempt suspended, to wait for something.
// - recurrence: the step recurs, and the last attempt said to go round again.
export type Cause = (typeof CAUSES)[number];

export interface Usage {
  // Attempts assigned to a worker, by why each was made. In a workspace,
  // those that ran in it, wherever their run was started.
  attempts: { [cause in Cause]: number };
  // Runs started, including those a step spawned.
  runs: number;
  // Worker sessions started.
  sessions: number;
}

const PAGE = 500;

// How many of a table's rows began in a period, in one workspace or in any.
// They're stored in the order they began, so a period's are found from the
// end, a page at a time, without reading what came before it.
function began(
  state: State,
  table: "runs" | "sessions",
  from: number,
  to: number,
  workspaceId: number | null,
): number {
  let count = 0;
  let before = Number.MAX_SAFE_INTEGER;
  for (;;) {
    const rows = state.sql.all<{ id: number; created_at: number; workspace_id: number | null }>(
      `SELECT id, created_at, workspace_id FROM ${table}
       WHERE id < ? ORDER BY id DESC LIMIT ${PAGE}`,
      before,
    );
    for (const row of rows) {
      if (row.created_at < from) return count;
      if (row.created_at >= to) continue;
      if (workspaceId === null || row.workspace_id === workspaceId) count++;
    }
    if (rows.length < PAGE) return count;
    before = rows.at(-1)!.id;
  }
}

// What was done from `from` up to, but not including, `to`: by the project,
// or in the workspace with this external id, which is nothing if there's no
// such workspace.
export function usage(state: State, from: number, to: number, workspace?: string): Usage {
  const attempts = Object.fromEntries(CAUSES.map((cause) => [cause, 0])) as Usage["attempts"];
  let workspaceId: number | null = null;
  if (workspace !== undefined) {
    const found = [...state.workspaces.values()].find((w) => w.externalId === workspace);
    if (!found) return { attempts, runs: 0, sessions: 0 };
    workspaceId = found.id;
  }
  // Read from the index alone, whichever it's for.
  const rows = state.sql.all<{ cause: number; count: number }>(
    `SELECT cause, COUNT(*) AS count FROM executions
     WHERE assigned_at >= ? AND assigned_at < ? ${workspaceId === null ? "" : "AND workspace_id = ?"}
     GROUP BY cause`,
    from,
    to,
    ...(workspaceId === null ? [] : [workspaceId]),
  );
  for (const { cause, count } of rows) attempts[CAUSES[cause] ?? "first"] += count;
  return {
    attempts,
    runs: began(state, "runs", from, to, workspaceId),
    sessions: began(state, "sessions", from, to, workspaceId),
  };
}

const HOUR_MS = 60 * 60 * 1000;

// How far back the executions topic goes: a day more than the 30 it's for, so
// that it covers 30 whole days wherever they're counted from.
const RECENT_HOURS = 31 * 24;

export const hourOf = (at: number) => Math.floor(at / HOUR_MS);

// The topic of a workspace's executions, as `usage` counts them, by the hour
// they were assigned in: an hour's number (since the epoch) to how many, for
// the hours with any, over the last 31 days. Hours are keyed absolutely, so
// that nothing moves as time passes, and an assignment only changes its own
// hour. Which day an hour is in depends on where it's seen from, so that's
// left to whoever's looking. (Hours that pass out of the period aren't taken
// out until the value's built again.)
export function executionsTopic(state: State, workspace: string) {
  const workspaceId = () =>
    [...state.workspaces.values()].find((w) => w.externalId === workspace)?.id;
  const count = (id: number, from: number, to: number) =>
    state.sql.all<{ hour: number; count: number }>(
      `SELECT assigned_at / ${HOUR_MS} AS hour, COUNT(*) AS count FROM executions
       WHERE assigned_at >= ? AND assigned_at < ? AND workspace_id = ?
       GROUP BY hour`,
      from,
      to,
      id,
    );
  return {
    root: [],
    full: () => {
      const id = workspaceId();
      if (id === undefined) return undefined;
      const now = state.now();
      const value: { [hour: string]: number } = {};
      for (const row of count(id, (hourOf(now) - RECENT_HOURS + 1) * HOUR_MS, now + HOUR_MS)) {
        value[row.hour] = row.count;
      }
      return value;
    },
    part: (hour: string) => {
      const id = workspaceId();
      if (id === undefined) return undefined;
      const from = Number(hour) * HOUR_MS;
      return count(id, from, from + HOUR_MS)[0]?.count;
    },
  };
}
