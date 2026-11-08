// Workspaces: their hierarchy and state. Held in memory as well as in SQL, since
// scheduling asks about them on nearly every operation, and there are few of them.

import { admit, cancel } from "./lifecycle.ts";
import type { Session, State } from "./state.ts";
import { WORKSPACE_ACTIVE, WORKSPACE_ARCHIVED, WORKSPACE_PAUSED } from "./state.ts";
import type { Json } from "./topics.ts";

const NAME = /^[a-z0-9_-]+(\/[a-z0-9_-]+)*$/i;

type Errors = { [key: string]: string };

export function loadWorkspaces(state: State): void {
  state.workspaces.clear();
  for (const row of state.sql.all<{
    id: number;
    external_id: string;
    base_id: number | null;
    state: number;
  }>("SELECT id, external_id, base_id, state FROM workspaces WHERE state != ?", WORKSPACE_ARCHIVED)) {
    state.workspaces.set(row.id, {
      id: row.id,
      externalId: row.external_id,
      baseId: row.base_id,
      state: row.state,
    });
  }
}

// Archived workspaces don't exist as far as anything asking by id is concerned.
export function liveWorkspaceId(state: State, external: Json | undefined): number | undefined {
  if (typeof external !== "string") return undefined;
  return state.sql.get<{ id: number }>(
    "SELECT id FROM workspaces WHERE external_id = ? AND state != ?",
    external,
    WORKSPACE_ARCHIVED,
  )?.id;
}

// The workspace a run was started in, which is what it belongs to.
export function runWorkspace(
  state: State,
  run: string,
): { id: number; name: string } | undefined {
  return state.sql.get<{ id: number; name: string }>(
    `SELECT w.id, w.name FROM runs r JOIN workspaces w ON w.id = r.workspace_id
     WHERE r.external_id = ?`,
    run,
  );
}

function checkName(state: State, name: Json | undefined, errors: Errors): void {
  if (typeof name !== "string" || !NAME.test(name)) {
    errors["name"] = "invalid";
  } else if (state.sql.get("SELECT 1 AS found FROM workspaces WHERE name = ?", name)) {
    errors["name"] = "exists";
  }
}

export function createWorkspace(
  state: State,
  name: Json | undefined,
  base: Json | undefined,
): { id: string } | { errors: Errors } {
  const errors: Errors = {};
  checkName(state, name, errors);
  const baseId = base ? liveWorkspaceId(state, base) : null;
  if (baseId === undefined) errors["baseId"] = "invalid";
  if (Object.keys(errors).length > 0) return { errors };

  const externalId = state.generateId("W", "workspaces", 3);
  const { id } = state.sql.get<{ id: number }>(
    `INSERT INTO workspaces (external_id, name, base_id, created_at)
     VALUES (?, ?, ?, ?) RETURNING id`,
    externalId,
    name as string,
    baseId ?? null,
    state.now(),
  )!;
  state.workspaces.set(id, {
    id,
    externalId,
    baseId: baseId ?? null,
    state: WORKSPACE_ACTIVE,
  });
  state.topics.touch("workspaces");
  return { id: externalId };
}

export function updateWorkspace(
  state: State,
  id: number,
  name: Json | undefined,
  base: Json | undefined,
): Errors | null {
  const workspace = state.workspaces.get(id)!;
  const errors: Errors = {};
  if (name !== undefined) {
    const current = state.sql.get<{ name: string }>(
      "SELECT name FROM workspaces WHERE id = ?",
      id,
    )!;
    if (name !== current.name) checkName(state, name, errors);
  }
  let baseId = workspace.baseId;
  if (base !== undefined) {
    const found = base === null ? null : liveWorkspaceId(state, base);
    // A workspace can't come to inherit from itself.
    if (found === undefined || (found !== null && state.chain(found).includes(id))) {
      errors["baseId"] = "invalid";
    } else {
      baseId = found;
    }
  }
  if (Object.keys(errors).length > 0) return errors;

  state.sql.run(
    "UPDATE workspaces SET name = COALESCE(?, name), base_id = ? WHERE id = ?",
    (name as string | undefined) ?? null,
    baseId,
    id,
  );
  workspace.baseId = baseId;
  state.topics.touch("workspaces");
  return null;
}

function setWorkspaceState(state: State, id: number, value: number): void {
  state.sql.run("UPDATE workspaces SET state = ? WHERE id = ?", value, id);
  state.workspaces.get(id)!.state = value;
  state.topics.touch("workspaces");
}

export function pauseWorkspace(state: State, id: number): void {
  setWorkspaceState(state, id, WORKSPACE_PAUSED);
}

// What was held back while it was paused is looked at afresh: it can have been
// waiting on nothing but the pause, for reuse or for a child run.
export function resumeWorkspace(state: State, id: number): void {
  setWorkspaceState(state, id, WORKSPACE_ACTIVE);
  for (const [key, queue] of [...state.queues]) {
    if (queue[0]?.workspaceId !== id) continue;
    state.queues.delete(key);
    for (const queued of queue) admit(state, queued);
  }
}

function dropSession(state: State, session: Session, now: number): void {
  state.sql.run("UPDATE sessions SET expired_at = ? WHERE id = ?", now, session.id);
  if (session.conn !== null) {
    state.workers.delete(session.conn);
    state.close(session.conn, "workspace_not_found");
  }
  state.removeSession(session);
}

// Ends everything in the workspace. Its name goes back to being available, as
// names belong to live workspaces.
export function archiveWorkspace(state: State, id: number): boolean {
  for (const workspace of state.workspaces.values()) {
    if (workspace.baseId === id) return false;
  }
  const { externalId } = state.workspaces.get(id)!;
  const now = state.now();
  for (const session of [...state.sessions.values()]) {
    if (session.workspaceId === id) dropSession(state, session, now);
  }
  const active = state.sql.all<{ run: string; step: number; attempt: number }>(
    `SELECT r.external_id AS run, e.step, e.attempt
     FROM executions e JOIN runs r ON r.id = e.run_id
     WHERE e.completed_at IS NULL AND e.workspace_id = ?`,
    id,
  );
  for (const { run, step, attempt } of active) cancel(state, `${run}:${step}:${attempt}`);
  state.sql.run(
    "UPDATE workspaces SET state = ?, name = name || '#' || external_id WHERE id = ?",
    WORKSPACE_ARCHIVED,
    id,
  );
  state.workspaces.delete(id);
  state.topics.touch("workspaces");
  state.topics.touch(`workspaces/${externalId}/manifests`);
  return true;
}
