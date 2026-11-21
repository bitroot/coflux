// Configuration, from the active epoch, which rotation kept the latest of
// everything in: workspaces, manifests, pools and the catalog. Tokens and
// secrets are in the admin store, or for 0.12.0 tokens are in the epoch.
// The history behind each (earlier names, manifests and pool definitions) isn't
// kept, as the engine keeps one row per thing.

import type { NodeSql } from "../sql.ts";
import type { Epoch, Obj, Principal } from "./epoch.ts";
import { OldDb } from "./old.ts";

const WORKSPACE_ARCHIVED = 2;
const LAUNCHER_TYPES = ["process", "docker", "kubernetes", "ecs", "lambda"];
const LAUNCH_POLICIES = ["gradual", "demand"];

// Engine workspace ids, by external id. Epochs number workspaces their own way.
export type Workspaces = Map<string, number>;

const principalJson = (principal: Principal | null) => principal && JSON.stringify(principal);

function latest<T>(epoch: Epoch, table: string, column: string, workspaceId: number) {
  return epoch.db.get<T & { created_at: number }>(
    `SELECT ${column}, created_at FROM ${table} WHERE workspace_id = ?
     ORDER BY created_at DESC, rowid DESC LIMIT 1`,
    workspaceId,
  );
}

export function migrateWorkspaces(sql: NodeSql, epochs: Epoch[]): Workspaces {
  const ids: Workspaces = new Map();
  const bases: [string, string][] = [];
  // Newest first, so a workspace is as the latest epoch that has it says. One
  // that's only in older epochs (which rotation shouldn't allow) still gets a row,
  // archived, so that runs in it have somewhere to be.
  for (const epoch of [...epochs].reverse()) {
    const newest = epoch === epochs.at(-1);
    for (const { id, external_id } of epoch.db.all<{ id: number; external_id: string }>(
      "SELECT id, external_id FROM workspaces ORDER BY id",
    )) {
      if (ids.has(external_id)) continue;
      const name = latest<{ name: string }>(epoch, "workspace_names", "name", id);
      const state = latest<{ state: number }>(epoch, "workspace_states", "state", id);
      const base = latest<{ base_workspace_id: number | null }>(
        epoch,
        "workspace_bases",
        "base_workspace_id",
        id,
      );
      const created = epoch.db.get<{ at: number | null }>(
        "SELECT MIN(created_at) AS at FROM workspace_names WHERE workspace_id = ?",
        id,
      );
      const archived = !newest || state?.state === WORKSPACE_ARCHIVED;
      // As the engine archives: the name goes back to being available.
      const workspaceName = archived
        ? `${name?.name ?? external_id}#${external_id}`
        : (name?.name ?? external_id);
      const { id: engineId } = sql.get<{ id: number }>(
        `INSERT INTO workspaces (external_id, name, state, created_at) VALUES (?, ?, ?, ?)
         RETURNING id`,
        external_id,
        workspaceName,
        archived ? WORKSPACE_ARCHIVED : (state?.state ?? 0),
        created?.at ?? 0,
      )!;
      ids.set(external_id, engineId);
      if (base?.base_workspace_id != null) {
        bases.push([external_id, epoch.workspace(base.base_workspace_id)]);
      }
    }
  }
  for (const [workspace, base] of bases) {
    sql.run("UPDATE workspaces SET base_id = ? WHERE id = ?", ids.get(base)!, ids.get(workspace)!);
  }
  return ids;
}

const decodeParams = (value: string | null): boolean | number[] =>
  value === null ? false : value === "*" ? true : value.split(",").map(Number);

// Positions as bits. By division rather than shifts, which are 32-bit.
export const decodeParamsSet = (value: number): number[] => {
  const indexes: number[] = [];
  for (let i = 0, rest = value; rest > 0; i++, rest = Math.floor(rest / 2)) {
    if (rest % 2 === 1) indexes.push(i);
  }
  return indexes;
};

const retriesOf = (limit: number, min: number, max: number) =>
  limit === 0
    ? null
    : { limit: limit === -1 ? null : limit, backoff_min_ms: min, backoff_max_ms: max };

export function cacheConfig(epoch: Epoch, id: number | null): Obj | null {
  if (id === null) return null;
  const maxAge = epoch.db.column("cache_configs", ["max_age_ms", "max_age"]);
  const row = epoch.db.get<{
    params: string | null;
    max_age_ms: number | null;
    namespace: string | null;
    version: string | null;
  }>(
    `SELECT params, ${maxAge} AS max_age_ms, namespace, version FROM cache_configs WHERE id = ?`,
    id,
  )!;
  return {
    params: decodeParams(row.params),
    max_age_ms: row.max_age_ms,
    namespace: row.namespace,
    version: row.version,
  };
}

interface WorkflowRow {
  name: string;
  parameter_set_id: number;
  instruction_id: number | null;
  wait_for: number;
  cache_config_id: number | null;
  defer_params: string | null;
  delay_ms: number;
  retry_limit: number;
  retry_backoff_min_ms: number;
  retry_backoff_max_ms: number;
  recurrent: number;
  timeout_ms: number | null;
  requires_tag_set_id: number | null;
  memo: number | null;
  streams_buffer: number | null;
  streams_timeout_ms: number | null;
  concurrency_limit: number;
  concurrency_params: string | null;
  concurrency_namespace: string | null;
}

// A workflow as a worker registers it, which is how the engine stores it.
function workflowDefinition(epoch: Epoch, row: WorkflowRow): Obj {
  const parameters = epoch.db
    .all<{ name: string; default_: string | null; annotation: string | null }>(
      "SELECT name, default_, annotation FROM parameter_set_items WHERE parameter_set_id = ? ORDER BY position",
      row.parameter_set_id,
    )
    .map((p) => {
      const parameter: Obj = { name: p.name };
      if (p.annotation !== null) parameter["annotation"] = p.annotation;
      if (p.default_ !== null) parameter["default"] = p.default_;
      return parameter;
    });
  const instruction =
    row.instruction_id === null
      ? null
      : epoch.db.get<{ content: string }>("SELECT content FROM instructions WHERE id = ?", row.instruction_id)!
          .content;
  const requires = epoch.tagSet(row.requires_tag_set_id);
  const streamsBuffer = row.streams_buffer;
  const streamsTimeout = row.streams_timeout_ms;
  const streams =
    streamsBuffer !== null || streamsTimeout !== null
      ? {
          buffer: streamsBuffer === -1 ? null : streamsBuffer,
          ...(streamsTimeout !== null ? { timeout_ms: streamsTimeout } : {}),
        }
      : null;
  const concurrencyLimit = row.concurrency_limit ?? 0;
  return {
    parameters,
    waitFor: decodeParamsSet(row.wait_for),
    cache: cacheConfig(epoch, row.cache_config_id),
    defer: row.defer_params === null ? null : { params: decodeParams(row.defer_params) },
    delayMs: row.delay_ms,
    retries: retriesOf(row.retry_limit, row.retry_backoff_min_ms, row.retry_backoff_max_ms),
    recurrent: row.recurrent === 1,
    timeoutMs: row.timeout_ms ?? 0,
    requires: Object.keys(requires).length > 0 ? requires : null,
    instruction,
    memo: row.memo === 1 ? true : null,
    streams,
    concurrency:
      concurrencyLimit > 0
        ? {
            limit: concurrencyLimit,
            params: decodeParams(row.concurrency_params),
            namespace: row.concurrency_namespace,
          }
        : null,
  };
}

export function migrateManifests(sql: NodeSql, epoch: Epoch, workspaces: Workspaces): number {
  const db = epoch.db;
  const columns = [
    "name",
    "parameter_set_id",
    "instruction_id",
    "wait_for",
    "cache_config_id",
    "defer_params",
    `${db.column("workflows", ["delay_ms", "delay"])} AS delay_ms`,
    "retry_limit",
    `${db.column("workflows", ["retry_backoff_min_ms", "retry_backoff_min"])} AS retry_backoff_min_ms`,
    `${db.column("workflows", ["retry_backoff_max_ms", "retry_backoff_max"])} AS retry_backoff_max_ms`,
    "recurrent",
    `${db.column("workflows", ["timeout_ms", "timeout"])} AS timeout_ms`,
    "requires_tag_set_id",
    `${db.column("workflows", ["memo"])} AS memo`,
    `${db.column("workflows", ["streams_buffer"])} AS streams_buffer`,
    `${db.column("workflows", ["streams_timeout_ms"])} AS streams_timeout_ms`,
    `${db.column("workflows", ["concurrency_limit"], "0")} AS concurrency_limit`,
    `${db.column("workflows", ["concurrency_params"])} AS concurrency_params`,
    `${db.column("workflows", ["concurrency_namespace"])} AS concurrency_namespace`,
  ].join(", ");
  // The latest per workspace and module; a null manifest is one that was removed.
  const current = db.all<{ workspace_id: number; module: string; manifest_id: number | null; created_at: number }>(
    `SELECT workspace_id, module, manifest_id, created_at FROM workspace_manifests wm
     WHERE rowid = (SELECT rowid FROM workspace_manifests
       WHERE workspace_id = wm.workspace_id AND module = wm.module
       ORDER BY created_at DESC, rowid DESC LIMIT 1)`,
  );
  let count = 0;
  for (const { workspace_id, module, manifest_id, created_at } of current) {
    if (manifest_id === null) continue;
    const targets: Obj = {};
    for (const row of db.all<WorkflowRow>(
      `SELECT ${columns} FROM workflows WHERE manifest_id = ? ORDER BY name`,
      manifest_id,
    )) {
      targets[row.name] = workflowDefinition(epoch, row);
    }
    sql.run(
      "INSERT INTO manifests (workspace_id, module, targets, created_at) VALUES (?, ?, ?, ?)",
      workspaces.get(epoch.workspace(workspace_id))!,
      module,
      JSON.stringify(targets),
      created_at,
    );
    count++;
  }
  return count;
}

const camel = (name: string) => name.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());

// Elixir kept a launcher's settings by their snake case names, and the engine
// keeps them as the API gives them. What's inside a setting (labels, node
// selectors) was kept as it was given, so it's left alone. A false is kept: for
// `server_secure` it's what says not to use TLS.
function launcherOf(epoch: Epoch, id: number | null): Obj | null {
  if (id === null) return null;
  const row = epoch.db.get<{ type: number; config: string }>(
    "SELECT type, config FROM launchers WHERE id = ?",
    id,
  )!;
  const config = JSON.parse(row.config) as Obj;
  const launcher: Obj = { type: LAUNCHER_TYPES[row.type]! };
  for (const [key, value] of Object.entries(config)) {
    if (value === null) continue;
    launcher[camel(key)] = value;
  }
  return launcher;
}

export function migratePools(sql: NodeSql, epoch: Epoch, workspaces: Workspaces): string[] {
  const db = epoch.db;
  const optional = (name: string) => `${db.column("pool_definitions", [name])} AS ${name}`;
  const current = db.all<{
    workspace_id: number;
    name: string;
    pool_definition_id: number | null;
    created_at: number;
    created_by: number | null;
  }>(
    `SELECT workspace_id, name, pool_definition_id, created_at, created_by FROM pools p
     WHERE id = (SELECT id FROM pools WHERE workspace_id = p.workspace_id AND name = p.name
       ORDER BY created_at DESC, id DESC LIMIT 1)`,
  );
  const migrated: string[] = [];
  for (const pool of current) {
    if (pool.pool_definition_id === null) continue;
    const row = db.get<{
      launcher_id: number | null;
      provides_tag_set_id: number | null;
      accepts_tag_set_id: number | null;
      idle_timeout_ms: number | null;
      launch_policy: number | null;
      max_workers: number | null;
      max_executions: number | null;
      max_duration_ms: number | null;
    }>(
      `SELECT launcher_id, provides_tag_set_id, ${optional("accepts_tag_set_id")},
         ${optional("idle_timeout_ms")}, ${optional("launch_policy")}, ${optional("max_workers")},
         ${optional("max_executions")}, ${optional("max_duration_ms")}
       FROM pool_definitions WHERE id = ?`,
      pool.pool_definition_id,
    )!;
    const modules = db
      .all<{ pattern: string }>(
        "SELECT pattern FROM pool_definition_modules WHERE pool_definition_id = ? ORDER BY rowid",
        pool.pool_definition_id,
      )
      .map((m) => m.pattern);
    const definition: Obj = {
      modules,
      provides: epoch.tagSet(row.provides_tag_set_id),
      accepts: epoch.tagSet(row.accepts_tag_set_id),
    };
    if (row.idle_timeout_ms !== null) definition["idleTimeoutMs"] = row.idle_timeout_ms;
    if (row.launch_policy !== null) definition["launchPolicy"] = LAUNCH_POLICIES[row.launch_policy]!;
    if (row.max_workers !== null) definition["maxWorkers"] = row.max_workers;
    if (row.max_executions !== null) definition["maxExecutions"] = row.max_executions;
    if (row.max_duration_ms !== null) definition["maxDurationMs"] = row.max_duration_ms;
    definition["launcher"] = launcherOf(epoch, row.launcher_id);
    const disabled = db.has("pool_states")
      ? db.get<{ state: number }>(
          `SELECT state FROM pool_states WHERE workspace_id = ? AND pool_name = ?
           ORDER BY created_at DESC, rowid DESC LIMIT 1`,
          pool.workspace_id,
          pool.name,
        )?.state === 1
      : false;
    const workspace = epoch.workspace(pool.workspace_id);
    sql.run(
      `INSERT INTO pools (workspace_id, name, definition, disabled, updated_at, updated_by)
       VALUES (?, ?, ?, ?, ?, ?)`,
      workspaces.get(workspace)!,
      pool.name,
      JSON.stringify(definition),
      disabled ? 1 : 0,
      pool.created_at,
      principalJson(epoch.principal(pool.created_by)),
    );
    migrated.push(`${workspace}/${pool.name}`);
  }
  return migrated;
}

// Launch and stop errors were kept as JSON; the engine keeps a code.
const errorText = (value: string | null): string | null => {
  if (value === null) return null;
  try {
    const parsed = JSON.parse(value) as Obj[string];
    return typeof parsed === "string" ? parsed : JSON.stringify(parsed);
  } catch {
    return value;
  }
};

// Workers the Elixir server launched for pools, for the pool topic's history,
// newest epoch first. None is the engine's to manage: one that was still active
// is recorded as deactivated now, as `migrated`. Each keeps its last session,
// for how many executions it ran, reusing one that's been brought over live.
export function migrateWorkers(
  sql: NodeSql,
  epochs: Epoch[],
  workspaces: Workspaces,
  now: number,
): { workers: number; active: number } {
  const seen = new Set<string>();
  let workers = 0;
  let active = 0;
  const rows: Parameters<typeof insertWorker>[1][] = [];
  for (const epoch of [...epochs].reverse()) {
    const db = epoch.db;
    for (const w of db.all<{
      id: number;
      external_id: string;
      workspace_id: number;
      pool: string;
      created_at: number;
      started_at: number | null;
      start_error: string | null;
      stopping_at: number | null;
      stop_error: string | null;
      deactivated_at: number | null;
      error: string | null;
      logs: string | null;
      state: number | null;
      session_id: number | null;
      executions: number;
    }>(
      `SELECT w.id, w.external_id, p.workspace_id, p.name AS pool, w.created_at,
         CASE WHEN r.error IS NULL THEN r.created_at END AS started_at, r.error AS start_error,
         (SELECT MIN(created_at) FROM worker_stops WHERE worker_id = w.id) AS stopping_at,
         sr.error AS stop_error, d.created_at AS deactivated_at, d.error, wl.content AS logs,
         (SELECT state FROM worker_states WHERE worker_id = w.id
          ORDER BY created_at DESC, rowid DESC LIMIT 1) AS state,
         ws.session_id, COALESCE(we.executions, 0) AS executions
       FROM workers w
       JOIN pools p ON p.id = w.pool_id
       LEFT JOIN worker_launch_results r ON r.worker_id = w.id
       LEFT JOIN worker_stops st ON st.id = (
         SELECT id FROM worker_stops WHERE worker_id = w.id ORDER BY created_at DESC LIMIT 1)
       LEFT JOIN worker_stop_results sr ON sr.worker_stop_id = st.id
       LEFT JOIN worker_deactivations d ON d.worker_id = w.id
       LEFT JOIN worker_logs wl ON wl.id = d.worker_log_id
       -- Sessions aren't indexed by worker, so each is found once for all.
       LEFT JOIN (SELECT worker_id, MAX(id) AS session_id FROM sessions
         WHERE worker_id IS NOT NULL GROUP BY worker_id) ws ON ws.worker_id = w.id
       LEFT JOIN (SELECT s.worker_id, COUNT(*) AS executions FROM assignments a
         JOIN sessions s ON s.id = a.session_id WHERE s.worker_id IS NOT NULL
         GROUP BY s.worker_id) we ON we.worker_id = w.id`,
    )) {
      if (seen.has(w.external_id)) continue;
      seen.add(w.external_id);
      const live = w.deactivated_at === null;
      if (live) active++;
      rows.push({ epoch, workspaces, now, live, ...w });
    }
  }
  // Oldest first, as the engine would have made them.
  rows.sort((a, b) => a.created_at - b.created_at);
  for (const row of rows) {
    insertWorker(sql, row);
    workers++;
  }
  return { workers, active };
}

function insertWorker(
  sql: NodeSql,
  w: {
    epoch: Epoch;
    workspaces: Workspaces;
    now: number;
    live: boolean;
    external_id: string;
    workspace_id: number;
    pool: string;
    created_at: number;
    started_at: number | null;
    start_error: string | null;
    stopping_at: number | null;
    stop_error: string | null;
    deactivated_at: number | null;
    error: string | null;
    logs: string | null;
    state: number | null;
    session_id: number | null;
    executions: number;
  },
): void {
  const workspaceId = w.workspaces.get(w.epoch.workspace(w.workspace_id))!;
  let sessionId: number | null = null;
  if (w.session_id !== null) {
    const session = w.epoch.db.get<{ external_id: string; created_at: number }>(
      "SELECT external_id, created_at FROM sessions WHERE id = ?",
      w.session_id,
    )!;
    sessionId =
      sql.get<{ id: number }>("SELECT id FROM sessions WHERE external_id = ?", session.external_id)?.id ??
      sql.get<{ id: number }>(
        `INSERT INTO sessions (external_id, secret_hash, workspace_id, provides, accepts,
           activation_timeout_ms, reconnection_timeout_ms, expired_at, executions, created_at)
         VALUES (?, '', ?, '{}', '{}', 0, 0, ?, ?, ?) RETURNING id`,
        session.external_id,
        workspaceId,
        w.deactivated_at ?? w.now,
        w.executions,
        session.created_at,
      )!.id;
  }
  sql.run(
    `INSERT INTO workers (external_id, workspace_id, pool, session_id, state, started_at,
       start_error, stopping_at, stop_error, deactivated_at, error, logs, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    w.external_id,
    workspaceId,
    w.pool,
    sessionId,
    w.state === 2 ? 2 : 0,
    w.started_at,
    errorText(w.start_error),
    w.stopping_at,
    errorText(w.stop_error),
    w.live ? w.now : w.deactivated_at,
    w.live ? "migrated" : w.error,
    w.logs,
    w.created_at,
  );
}

interface TokenRow {
  external_id: string;
  token_hash: string;
  name: string | null;
  workspaces: string | null;
  created_by: string | null;
  created_at: number;
  expires_at: number | null;
  revoked_at: number | null;
}

// Both hash a token's random part the same way, and sign it with the same key,
// so a token that worked before works after.
export function migrateTokens(sql: NodeSql, epoch: Epoch, admin: string | null): number {
  let rows: TokenRow[] = [];
  if (admin) {
    const db = new OldDb(admin);
    try {
      if (db.has("tokens")) {
        rows = db
          .all<TokenRow & { created_by_type: string | null; created_by_external_id: string | null }>(
            "SELECT * FROM tokens ORDER BY id",
          )
          .map((row) => ({
            ...row,
            created_by:
              row.created_by_type && row.created_by_external_id
                ? JSON.stringify({ type: row.created_by_type, externalId: row.created_by_external_id })
                : null,
          }));
      }
    } finally {
      db.close();
    }
  }
  // Before the admin store, or before the server had started since it was
  // added, which is when it moved them.
  if (rows.length === 0 && epoch.db.has("tokens")) {
    rows = epoch.db
      .all<Omit<TokenRow, "created_by"> & { created_by: number | null }>("SELECT * FROM tokens ORDER BY id")
      .map((row) => ({ ...row, created_by: principalJson(epoch.principal(row.created_by)) }));
  }
  for (const row of rows) {
    sql.run(
      `INSERT INTO tokens (external_id, token_hash, name, workspaces, created_by, created_at,
         expires_at, revoked_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      row.external_id,
      row.token_hash,
      row.name,
      row.workspaces,
      row.created_by,
      row.created_at,
      row.expires_at,
      row.revoked_at,
    );
  }
  return rows.length;
}

// Encrypted the same way, bound to the same project, scope, name and version,
// with the tag appended in both, so they're copied as they are. 0.12.0 had none.
export function migrateSecrets(sql: NodeSql, admin: string | null): number {
  if (!admin) return 0;
  const db = new OldDb(admin);
  try {
    if (!db.has("secrets")) return 0;
    const rows = db.all<{
      workspaces: string;
      name: string;
      version: number;
      nonce: Uint8Array;
      ciphertext: Uint8Array;
      created_at: number;
      updated_at: number;
      updated_by_type: string | null;
      updated_by_external_id: string | null;
    }>("SELECT * FROM secrets ORDER BY id");
    for (const row of rows) {
      sql.run(
        `INSERT INTO secrets (name, scope, version, nonce, ciphertext, created_at, updated_at,
           updated_by)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        row.name,
        row.workspaces,
        row.version,
        row.nonce,
        row.ciphertext,
        row.created_at,
        row.updated_at,
        row.updated_by_type && row.updated_by_external_id
          ? JSON.stringify({ type: row.updated_by_type, externalId: row.updated_by_external_id })
          : null,
      );
    }
    return rows.length;
  } finally {
    db.close();
  }
}

// The catalog, ids and all: the id is its clock, which executions' snapshots
// are stated in. Rotation copied it whole into each epoch, so the active one has
// all of it.
export function migrateCatalog(sql: NodeSql, epoch: Epoch, workspaces: Workspaces): number {
  if (!epoch.db.has("catalog_versions")) return 0;
  const rows = epoch.db.all<{
    id: number;
    path: string;
    workspace_id: number;
    number: number;
    value_id: number;
    execution_ref_id: number | null;
    created_by: number | null;
    created_at: number;
  }>("SELECT * FROM catalog_versions ORDER BY id");
  for (const row of rows) {
    sql.run(
      `INSERT INTO catalog_versions (id, path, number, workspace_id, value, published_by,
         created_by, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      row.id,
      row.path,
      row.number,
      workspaces.get(epoch.workspace(row.workspace_id))!,
      JSON.stringify(epoch.value(row.value_id)),
      row.execution_ref_id === null ? null : epoch.ref(row.execution_ref_id).executionId,
      principalJson(epoch.principal(row.created_by)),
      row.created_at,
    );
  }
  return rows.length;
}
