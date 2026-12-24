// The catalog: paths holding versioned values, shared by a workspace and every
// workspace based on it.
//
// A reader in a workspace sees every version published there or in any of its
// bases, and the latest is the newest, wherever it came from. An execution reads
// through a snapshot, fixed when it's assigned, plus whatever its own run has
// published since, so it sees one consistent catalog for its whole life. A
// version named by number is an immutable reference, so the snapshot doesn't
// apply to it.
//
// An execution can also wait for what comes after a version. Like any other wait
// that's held as a durable gate or a parked call, keyed by the path, the number
// it's waiting to be passed, and the waiter's workspace, which decides whether a
// publish is one it can see.

import {
  type Key,
  executionKey,
  recordDependency,
  resolved,
} from "./lifecycle.ts";
import { parsePrincipal, principalJson } from "./auth.ts";
import type { State } from "./state.ts";
import type { Json } from "./topics.ts";
import { type Stored, valueKey, wireValue } from "./values.ts";

const SEGMENT = /^[A-Za-z0-9_.-]+$/;
const MAX_PATH_LENGTH = 512;

// The topic group every workspace's catalog is in.
export const CATALOG_GROUP = "\0catalog";

interface VersionRow {
  id: number;
  path: string;
  number: number;
  workspace_id: number;
  value: string;
  published_by: string | null;
  created_by: string | null;
  created_at: number;
}

const COLUMNS = "id, path, number, workspace_id, value, published_by, created_by, created_at";

// Slash-separated segments, with no empty, `.` or `..` one. `@` and `:` are left
// out so that `path@6` can name a version.
export function validPath(path: Json | undefined): path is string {
  if (typeof path !== "string" || path === "" || path.length > MAX_PATH_LENGTH) return false;
  return path
    .split("/")
    .every((segment) => segment !== "." && segment !== ".." && SEGMENT.test(segment));
}

const placeholders = (chain: number[]) => chain.map(() => "?").join(", ");

// The latest version visible from a chain, as of a snapshot (null for none),
// except that whatever the run published is visible regardless. Within a path,
// number order is id order, so this walks the path's index from the top.
function head(
  state: State,
  path: string,
  chain: number[],
  pin: number | null = null,
  run: string | null = null,
): VersionRow | undefined {
  if (pin === null) {
    return state.sql.get<VersionRow>(
      `SELECT ${COLUMNS} FROM catalog_versions
       WHERE path = ? AND workspace_id IN (${placeholders(chain)})
       ORDER BY number DESC LIMIT 1`,
      path,
      ...chain,
    );
  }
  // Execution ids are `<run>:<step>:<attempt>`, and ';' follows ':'.
  return state.sql.get<VersionRow>(
    `SELECT ${COLUMNS} FROM catalog_versions
     WHERE path = ? AND workspace_id IN (${placeholders(chain)})
       AND (id <= ? OR (published_by >= ? AND published_by < ?))
     ORDER BY number DESC LIMIT 1`,
    path,
    ...chain,
    pin,
    `${run}:`,
    `${run};`,
  );
}

// A version by number, wherever it was published. A number is allocated once
// per path, so one that isn't visible never will be.
function byNumber(state: State, path: string, number: number): VersionRow | undefined {
  return state.sql.get<VersionRow>(
    `SELECT ${COLUMNS} FROM catalog_versions WHERE path = ? AND number = ?`,
    path,
    number,
  );
}

// The first visible version after a number. The snapshot doesn't apply: this is
// the waiting side, and seeing past it is the point.
function after(
  state: State,
  path: string,
  chain: number[],
  number: number,
): VersionRow | undefined {
  return state.sql.get<VersionRow>(
    `SELECT ${COLUMNS} FROM catalog_versions
     WHERE path = ? AND number > ? AND workspace_id IN (${placeholders(chain)})
     ORDER BY number LIMIT 1`,
    path,
    number,
    ...chain,
  );
}

// The catalog's clock: the newest version's id, or 0 before there are any.
export function clock(state: State): number {
  return state.sql.get<{ id: number }>("SELECT COALESCE(MAX(id), 0) AS id FROM catalog_versions")!
    .id;
}

// A version as topics and the API show it.
function versionValue(state: State, row: VersionRow): Json {
  const workspace =
    state.workspaces.get(row.workspace_id)?.externalId ??
    state.sql.get<{ external_id: string }>(
      "SELECT external_id FROM workspaces WHERE id = ?",
      row.workspace_id,
    )!.external_id;
  return {
    path: row.path,
    number: row.number,
    sequence: row.id,
    value: JSON.parse(row.value) as Json,
    createdAt: row.created_at,
    workspaceId: workspace,
    publishedBy: row.published_by,
    createdBy: parsePrincipal(row.created_by),
  };
}

const versionKey = (row: { path: string; number: number }) => `${row.path}@${row.number}`;

// Whether a value refers to an asset that doesn't exist, which can't be published.
export const missingAsset = (value: Stored) =>
  (value["references"] as Stored[]).some((r) => r["type"] === "asset" && r["asset"] === null);

// Publishes a value, unless it's what the path already holds as the publisher
// sees it, in which case that version is the answer. That's what makes a publish
// safe to repeat after a suspension. If the request has a key, and has already
// published a version, that's the answer, whatever's been published since.
export function publish(
  state: State,
  path: string,
  workspaceId: number,
  value: Stored,
  publisher: Key | null,
  requestKey: number | null = null,
): { version: Json; number: number; created: boolean } {
  const by = publisher && `${publisher.run}:${publisher.step}:${publisher.attempt}`;
  if (by !== null && requestKey !== null) {
    const made = state.sql.get<VersionRow>(
      `SELECT ${COLUMNS} FROM catalog_versions WHERE published_by = ? AND request_key = ?`,
      by,
      requestKey,
    );
    if (made) return { version: versionValue(state, made), number: made.number, created: false };
  }
  const existing = head(state, path, state.chain(workspaceId));
  if (existing && sameValue(JSON.parse(existing.value) as Stored, value)) {
    return { version: versionValue(state, existing), number: existing.number, created: false };
  }
  const { number } = state.sql.get<{ number: number }>(
    "SELECT COALESCE(MAX(number), 0) + 1 AS number FROM catalog_versions WHERE path = ?",
    path,
  )!;
  const row = state.sql.get<VersionRow>(
    `INSERT INTO catalog_versions (path, number, workspace_id, value, published_by, created_by,
       request_key, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING ${COLUMNS}`,
    path,
    number,
    workspaceId,
    JSON.stringify(value),
    by,
    principalJson(state.actor),
    requestKey,
    state.now(),
  )!;
  if (publisher) recordPublished(state, publisher, row.id);
  state.topics.touchGroup(CATALOG_GROUP, path);
  wake(state, row);
  return { version: versionValue(state, row), number, created: true };
}

const sameValue = (a: Stored, b: Stored) =>
  JSON.stringify(valueKey(a)) === JSON.stringify(valueKey(b));

function recordPublished(state: State, key: Key, id: number): void {
  const row = state.sql.get<{ published: string | null }>(
    "SELECT published FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  )!;
  state.sql.run(
    "UPDATE executions SET published = ? WHERE run_id = ? AND step = ? AND attempt = ?",
    JSON.stringify([...(row.published ? (JSON.parse(row.published) as number[]) : []), id]),
    key.runId,
    key.step,
    key.attempt,
  );
  state.touchStep(key.run, key.step);
}

// What an attempt published, as its run topic shows it: by `path@number`.
export function publishedBy(state: State, published: string | null): Json {
  const value: { [key: string]: Json } = {};
  for (const id of published ? (JSON.parse(published) as number[]) : []) {
    const row = state.sql.get<VersionRow>(
      `SELECT ${COLUMNS} FROM catalog_versions WHERE id = ?`,
      id,
    );
    if (row) value[versionKey(row)] = versionValue(state, row);
  }
  return value;
}

// Reading, by executions

interface Reader {
  key: Key;
  workspaceId: number;
  pin: number | null;
}

function reader(state: State, key: Key): Reader {
  const row = state.sql.get<{ workspace_id: number; catalog_sequence: number | null }>(
    `SELECT workspace_id, catalog_sequence FROM executions
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    key.runId,
    key.step,
    key.attempt,
  )!;
  return { key, workspaceId: row.workspace_id, pin: row.catalog_sequence };
}

// The latest version as an execution sees it. An execution not yet assigned has
// no snapshot, so it sees everything.
function current(state: State, r: Reader, path: string): VersionRow | undefined {
  const chain = state.chain(r.workspaceId);
  return r.pin === null ? head(state, path, chain) : head(state, path, chain, r.pin, r.key.run);
}

function recordRead(state: State, key: Key, row: VersionRow): void {
  recordDependency(state, key, versionKey(row), {
    type: "catalog",
    path: row.path,
    number: row.number,
    version: versionValue(state, row),
  });
}

// A version for an execution: by number, or the latest it can see. Recorded as
// what it read.
export function get(
  state: State,
  key: Key,
  path: string,
  number: number | null,
): { number: number; value: Json[] } | null | "invisible" {
  const r = reader(state, key);
  let row: VersionRow | undefined;
  if (number === null) {
    row = current(state, r, path);
  } else {
    row = byNumber(state, path, number);
    if (row && !state.chain(r.workspaceId).includes(row.workspace_id)) return "invisible";
  }
  if (!row) return null;
  recordRead(state, key, row);
  return { number: row.number, value: wireValue(JSON.parse(row.value) as Stored) };
}

// Snapshots

// The snapshot an execution takes when it's assigned. One chosen for it wins.
// Otherwise one gated on a catalog wait takes the clock, as it exists to see past
// what its predecessor saw. Otherwise it's what the last assigned attempt saw, so
// a retry, a re-run, or the resumption of a suspension sees the same catalog,
// unless that attempt recurred, since each iteration starts afresh. Otherwise the
// run's, and failing that the clock.
export function resolvePin(state: State, key: Key): number {
  const own = state.sql.get<{ catalog_sequence: number | null }>(
    "SELECT catalog_sequence FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  if (own?.catalog_sequence != null) return own.catalog_sequence;
  // A catalog wait is the only dependency recorded with a trailing '+'.
  const gated = state.sql.get(
    `SELECT 1 AS found FROM execution_dependencies
     WHERE run_id = ? AND step = ? AND attempt = ? AND dependency LIKE '%+' LIMIT 1`,
    key.runId,
    key.step,
    key.attempt,
  );
  if (gated) return clock(state);
  const previous = state.sql.get<{ catalog_sequence: number | null; completion_kind: string | null }>(
    `SELECT catalog_sequence, completion_kind FROM executions
     WHERE run_id = ? AND step = ? AND attempt < ? AND assigned_at IS NOT NULL
     ORDER BY attempt DESC LIMIT 1`,
    key.runId,
    key.step,
    key.attempt,
  );
  if (previous?.completion_kind === "recurred") return clock(state);
  if (previous?.catalog_sequence != null) return previous.catalog_sequence;
  const run = state.sql.get<{ options: string }>(
    "SELECT options FROM runs WHERE id = ?",
    key.runId,
  )!;
  return (JSON.parse(run.options) as { catalog?: number }).catalog ?? clock(state);
}

// The `catalog` option of a submit or a re-run: `latest` for the clock now, or
// `path@n` for the catalog as it was when that version was published, which has
// to be one the workspace can see.
export function catalogOption(
  state: State,
  workspaceId: number,
  option: Json | undefined,
): { sequence: number | null } | { error: "invalid" | "not_found" | "invisible" } {
  if (option === undefined || option === null) return { sequence: null };
  if (option === "latest") return { sequence: clock(state) };
  if (typeof option !== "string") return { error: "invalid" };
  const parts = option.split("@");
  const number = /^\+?\d+$/.test(parts[1] ?? "") ? Number(parts[1]) : 0;
  if (parts.length !== 2 || !validPath(parts[0]) || number <= 0) return { error: "invalid" };
  const row = byNumber(state, parts[0], number);
  if (!row) return { error: "not_found" };
  if (!state.chain(workspaceId).includes(row.workspace_id)) return { error: "invisible" };
  return { sequence: row.id };
}

// Waiting

const WAIT = /^([A-Za-z0-9_.\-/]+)@(\d+)\+(\d+)$/;

const waitKey = (path: string, number: number, workspaceId: number) =>
  `${path}@${number}+${workspaceId}`;

export function parseCatalogWait(
  id: string,
): { path: string; number: number; workspaceId: number } | null {
  const match = WAIT.exec(id);
  return match
    ? { path: match[1]!, number: Number(match[2]), workspaceId: Number(match[3]) }
    : null;
}

export const isCatalogWait = (id: string) => WAIT.test(id);

// What a wait is for, as the run topic keys it: apart from a read of that version.
const dependencyKey = (path: string, number: number) => `${path}@${number}+`;

// A wait for what follows a number at a path, or without one, what follows
// whatever the execution can see, so that its own publish never wakes it.
export function waitFor(state: State, key: Key, path: string, number: number | null): string {
  const r = reader(state, key);
  const from = number ?? current(state, r, path)?.number ?? 0;
  return waitKey(path, from, r.workspaceId);
}

function next(state: State, id: string): VersionRow | undefined {
  const { path, number, workspaceId } = parseCatalogWait(id)!;
  return after(state, path, state.chain(workspaceId), number);
}

// The answer to a select: the number of the version that met it.
export function catalogOutcome(state: State, id: string): Stored | null {
  const row = next(state, id);
  return row ? { status: "ok", value: ["raw", row.number, []] } : null;
}

// What a select that a wait won hands back is recorded as read.
export function recordWon(state: State, key: Key, id: string): void {
  const row = next(state, id);
  if (row) recordRead(state, key, row);
}

export function recordCatalogWait(state: State, key: Key, id: string): void {
  const { path, number } = parseCatalogWait(id)!;
  recordDependency(state, key, dependencyKey(path, number), {
    type: "catalog",
    path,
    number,
    version: null,
  });
}

// Whether a wait the topic shows is still holding the attempt back.
export const catalogWaitPending = (id: string, waits: Set<string>) =>
  [...waits].some((w) => w.startsWith(id));

// What the queue shows an execution waiting on.
export function catalogGate(id: string): Json {
  const { path, number } = parseCatalogWait(id)!;
  return { type: "catalog", path, number };
}

// Parked calls, by path, so that a publish needn't look through all of them.
export function indexCatalogWait(state: State, id: string): void {
  const wait = parseCatalogWait(id);
  if (!wait) return;
  let ids = state.catalogWaiting.get(wait.path);
  if (!ids) state.catalogWaiting.set(wait.path, (ids = new Set()));
  ids.add(id);
}

export function unindexCatalogWait(state: State, id: string): void {
  const wait = parseCatalogWait(id);
  const ids = wait && state.catalogWaiting.get(wait.path);
  ids?.delete(id);
  if (wait && ids?.size === 0) state.catalogWaiting.delete(wait.path);
}

// A version landed: whatever was waiting to be passed at its path, from a
// workspace that can see it, has its answer. A parked call gets whatever is next
// for it, which is this version unless one landed in between, as what it read.
function wake(state: State, row: VersionRow): void {
  const due = new Set<string>();
  const check = (id: string) => {
    const wait = parseCatalogWait(id);
    if (
      wait &&
      wait.path === row.path &&
      wait.number < row.number &&
      state.chain(wait.workspaceId).includes(row.workspace_id)
    ) {
      due.add(id);
    }
  };
  // A range rather than LIKE, which the index can use. '@' + 1 is 'A', and a
  // path can't contain '@', so this is exactly the path's waits.
  for (const { dependency } of state.sql.all<{ dependency: string }>(
    "SELECT DISTINCT dependency FROM execution_waits WHERE dependency >= ? AND dependency < ?",
    `${row.path}@`,
    `${row.path}A`,
  )) {
    check(dependency);
  }
  for (const id of state.catalogWaiting.get(row.path) ?? []) check(id);
  for (const id of due) {
    for (const waiter of state.waiting.get(id) ?? []) {
      const key = executionKey(state, waiter.from);
      if (key) recordWon(state, key, id);
    }
    resolved(state, id);
  }
}

// Listing, for the API and the catalog topic

function chainOf(state: State, workspace: string): number[] | undefined {
  for (const w of state.workspaces.values()) {
    if (w.externalId === workspace) return state.chain(w.id);
  }
  return undefined;
}

// The latest version of every path under a prefix, by path. The prefix is a
// range rather than LIKE, which the index can use, and which has no limit on
// its length.
export function heads(state: State, chain: number[], prefix: string | null): Json[] {
  const bounds: string[] = [];
  let where = "";
  if (prefix) {
    const last = prefix.charCodeAt(prefix.length - 1);
    where = "path >= ? AND path < ? AND";
    bounds.push(prefix, prefix.slice(0, -1) + String.fromCharCode(last + 1));
  }
  // SQLite takes the other columns from the row that has the MAX.
  return state.sql
    .all<VersionRow & { top: number }>(
      `SELECT ${COLUMNS}, MAX(number) AS top FROM catalog_versions
       WHERE ${where} workspace_id IN (${placeholders(chain)})
       GROUP BY path ORDER BY path`,
      ...bounds,
      ...chain,
    )
    .map((row) => versionValue(state, row));
}

// A path's visible versions, newest first, below a number if one's given.
export function versions(
  state: State,
  path: string,
  chain: number[],
  limit: number,
  before: number | null,
): Json[] {
  return state.sql
    .all<VersionRow>(
      `SELECT ${COLUMNS} FROM catalog_versions
       WHERE path = ? AND number < ? AND workspace_id IN (${placeholders(chain)})
       ORDER BY number DESC LIMIT ?`,
      path,
      before ?? Number.MAX_SAFE_INTEGER,
      ...chain,
      limit,
    )
    .map((row) => versionValue(state, row));
}

// The catalog topic: the latest version of every path a workspace can see.
export function catalogTopic(state: State, workspace: string) {
  return {
    root: [] as string[],
    group: CATALOG_GROUP,
    full: (): Json | undefined => {
      const chain = chainOf(state, workspace);
      if (!chain) return undefined;
      const value: { [path: string]: Json } = {};
      for (const version of heads(state, chain, null)) {
        value[(version as Stored)["path"] as string] = version;
      }
      return value;
    },
    part: (path: string): Json | undefined => {
      const chain = chainOf(state, workspace);
      const row = chain && head(state, path, chain);
      return row ? versionValue(state, row) : undefined;
    },
  };
}
