// Workspaces: their hierarchy and state. Held in memory as well as in SQL, since
// scheduling asks about them on nearly every operation, and there are few of them.
// In SQL each change is a version (see the schema): the live ones are loaded
// from their latest, and an archived one is only read when it's asked about.

import { principalJson } from "./auth.ts";
import { admit, cancel } from "./lifecycle.ts";
import type { Session, State, Workspace } from "./state.ts";
import { WORKSPACE_ACTIVE, WORKSPACE_ARCHIVED, WORKSPACE_PAUSED } from "./state.ts";
import type { Json } from "./topics.ts";

const NAME = /^[a-z0-9_-]+(\/[a-z0-9_-]+)*$/i;

type Errors = { [key: string]: string };

// Every workspace as its latest version has it, archived ones included. A
// cross join, as that fixes the order, so that it walks the workspaces and
// seeks each one's latest, rather than scanning every version.
export const WORKSPACES = `
  SELECT w.id, w.external_id, v.name, v.base_id, v.state FROM workspaces w
  CROSS JOIN workspace_versions v ON v.workspace_id = w.id
    AND v.version = (SELECT MAX(version) FROM workspace_versions WHERE workspace_id = w.id)`;

export interface WorkspaceRow {
  id: number;
  external_id: string;
  name: string;
  base_id: number | null;
  state: number;
}

export function loadWorkspaces(state: State): void {
  state.workspaces.clear();
  for (const row of state.sql.all<WorkspaceRow>(WORKSPACES)) {
    if (row.state === WORKSPACE_ARCHIVED) continue;
    state.workspaces.set(row.id, {
      id: row.id,
      externalId: row.external_id,
      name: row.name,
      baseId: row.base_id,
      state: row.state,
    });
  }
}

// Archived workspaces don't exist as far as anything asking by id is concerned.
export function liveWorkspace(state: State, external: Json | undefined): Workspace | undefined {
  if (typeof external !== "string") return undefined;
  for (const workspace of state.workspaces.values()) {
    if (workspace.externalId === external) return workspace;
  }
  return undefined;
}

export const liveWorkspaceId = (state: State, external: Json | undefined) =>
  liveWorkspace(state, external)?.id;

// A workspace's name, archived or not.
export function workspaceName(state: State, id: number): string | undefined {
  return (
    state.workspaces.get(id)?.name ??
    state.sql.get<{ name: string }>(
      "SELECT name FROM workspace_versions WHERE workspace_id = ? ORDER BY version DESC LIMIT 1",
      id,
    )?.name
  );
}

// The workspace a run was started in, which is what it belongs to.
export function runWorkspace(
  state: State,
  run: string,
): { id: number; name: string } | undefined {
  const row = state.sql.get<{ workspace_id: number }>(
    "SELECT workspace_id FROM runs WHERE external_id = ?",
    run,
  );
  const name = row && workspaceName(state, row.workspace_id);
  return name === undefined ? undefined : { id: row!.workspace_id, name };
}

function checkName(state: State, name: Json | undefined, errors: Errors): void {
  if (typeof name !== "string" || !NAME.test(name)) {
    errors["name"] = "invalid";
  } else if ([...state.workspaces.values()].some((w) => w.name === name)) {
    errors["name"] = "exists";
  }
}

// Appends what the workspace now is, from memory, which the caller has changed.
function saveWorkspace(state: State, workspace: Workspace): void {
  state.sql.run(
    `INSERT INTO workspace_versions
       (workspace_id, version, name, base_id, state, created_at, created_by)
     VALUES (?, (SELECT COALESCE(MAX(version), 0) + 1 FROM workspace_versions
       WHERE workspace_id = ?), ?, ?, ?, ?, ?)`,
    workspace.id,
    workspace.id,
    workspace.name,
    workspace.baseId,
    workspace.state,
    state.now(),
    principalJson(state.actor),
  );
  state.topics.touch("workspaces");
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
  // The name column holds nothing of use: see the schema.
  const { id } = state.sql.get<{ id: number }>(
    "INSERT INTO workspaces (external_id, name, created_at) VALUES (?, ?, ?) RETURNING id",
    externalId,
    `#${externalId}`,
    state.now(),
  )!;
  const workspace: Workspace = {
    id,
    externalId,
    name: name as string,
    baseId: baseId ?? null,
    state: WORKSPACE_ACTIVE,
  };
  state.workspaces.set(id, workspace);
  saveWorkspace(state, workspace);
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
  if (name !== undefined && name !== workspace.name) checkName(state, name, errors);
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

  const renamed = (name as string | undefined) ?? workspace.name;
  if (renamed === workspace.name && baseId === workspace.baseId) return null;
  workspace.name = renamed;
  workspace.baseId = baseId;
  saveWorkspace(state, workspace);
  return null;
}

function setWorkspaceState(state: State, id: number, value: number): void {
  const workspace = state.workspaces.get(id)!;
  if (workspace.state === value) return;
  workspace.state = value;
  saveWorkspace(state, workspace);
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
  state.sql.run("UPDATE sessions SET expired_at = ?, secret_hash = '' WHERE id = ?", now, session.id);
  if (session.conn !== null) {
    state.workers.delete(session.conn);
    state.close(session.conn, "workspace_not_found");
  }
  state.removeSession(session);
}

// Ends everything in the workspace. Its name goes back to being available, as
// names belong to live workspaces, though it keeps it.
export function archiveWorkspace(state: State, id: number): boolean {
  for (const workspace of state.workspaces.values()) {
    if (workspace.baseId === id) return false;
  }
  const workspace = state.workspaces.get(id)!;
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
  workspace.state = WORKSPACE_ARCHIVED;
  saveWorkspace(state, workspace);
  state.workspaces.delete(id);
  state.topics.touch(`workspaces/${workspace.externalId}/manifests`);
  return true;
}
