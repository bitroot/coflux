// Configuration: workspaces, manifests, pools and the catalog, and tokens and
// secrets, which are in the admin store, or for 0.12.0 tokens are in the epoch.
// The engine keeps configuration as history, as Elixir did, so each change
// comes across as a version. Rotation copied the latest of each into the next
// epoch, with its time and who made it (every pool change, in `main`), so the
// history is read from all of them, each change once.

import { storedDefinition } from "@coflux/core";
import type { NodeSql } from "../sql.ts";
import type { Epoch, Json, Obj, Principal } from "./epoch.ts";
import { OldDb } from "./old.ts";

const WORKSPACE_ARCHIVED = 2;
const LAUNCHER_TYPES = ["process", "docker", "kubernetes", "ecs", "lambda"];
const LAUNCH_POLICIES = ["gradual", "demand"];

// Engine workspace ids, by external id. Epochs number workspaces their own way.
export type Workspaces = Map<string, number>;

const principalJson = (principal: Principal | null) => principal && JSON.stringify(principal);

// A change to something, as some epoch has it.
interface Change<T> {
  at: number;
  by: string | null;
  value: T;
}

// Each change once, oldest first, keeping the order they were made in where
// they share a time. A copy has the same time and the same value.
function distinct<T>(changes: Change<T>[]): Change<T>[] {
  const seen = new Set<string>();
  return changes
    .filter((change) => {
      const key = JSON.stringify([change.at, change.value]);
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    })
    .sort((a, b) => a.at - b.at);
}

// What a thing was after each change, from changes to its parts, which are
// merged in time order: those made at once (a workspace's name, base and state
// when it's made) are one version. One that changes nothing isn't a version,
// and there's none until `ready` says there's enough of it for a first.
function versions<T extends Obj>(
  initial: T,
  parts: { [K in keyof T]?: Change<T[K]>[] },
  ready: (value: T) => boolean = () => true,
): Change<T>[] {
  const changes = (Object.entries(parts) as [string, Change<Json>[] | undefined][])
    .flatMap(([key, list]) => (list ?? []).map((change) => ({ ...change, key })))
    .sort((a, b) => a.at - b.at);
  const result: Change<T>[] = [];
  let current = initial;
  let last: string | null = null;
  for (let i = 0; i < changes.length; ) {
    const { at } = changes[i]!;
    let by: string | null = null;
    for (; i < changes.length && changes[i]!.at === at; i++) {
      current = { ...current, [changes[i]!.key]: changes[i]!.value };
      by ??= changes[i]!.by;
    }
    const key = JSON.stringify(current);
    if (key === last || (last === null && !ready(current))) continue;
    result.push({ at, by, value: current });
    last = key;
  }
  return result;
}

// One part of something's history from each epoch, by the epoch's own key
// for the thing, which `key` makes the same across them.
function changes<T>(
  epochs: Epoch[],
  table: string,
  column: string,
  key: (epoch: Epoch, row: Obj) => string,
  value: (epoch: Epoch, row: Obj) => T,
): Map<string, Change<T>[]> {
  const found = new Map<string, Change<T>[]>();
  for (const epoch of epochs) {
    if (!epoch.db.has(table)) continue;
    const by = epoch.db.column(table, ["created_by"]);
    for (const row of epoch.db.all<Obj & { created_at: number; created_by: number | null }>(
      `SELECT *, ${column} AS value, ${by} AS created_by FROM ${table} ORDER BY created_at, rowid`,
    )) {
      const k = key(epoch, row);
      let list = found.get(k);
      if (!list) found.set(k, (list = []));
      list.push({
        at: row.created_at,
        by: principalJson(epoch.principal(row.created_by)),
        value: value(epoch, row),
      });
    }
  }
  for (const [k, list] of found) found.set(k, distinct(list));
  return found;
}

type WorkspaceVersion = { name: string | null; base: string | null; state: number };

export function migrateWorkspaces(sql: NodeSql, epochs: Epoch[]): Workspaces {
  const byWorkspace = (epoch: Epoch, row: Obj) => epoch.workspace(row["workspace_id"] as number);
  const names = changes(epochs, "workspace_names", "name", byWorkspace, (_, r) => r["value"] as string);
  const states = changes(epochs, "workspace_states", "state", byWorkspace, (_, r) => r["value"] as number);
  const bases = changes(epochs, "workspace_bases", "base_workspace_id", byWorkspace, (epoch, r) =>
    r["value"] === null ? null : epoch.workspace(r["value"] as number),
  );
  const externalIds = (epoch: Epoch) =>
    epoch.db
      .all<{ external_id: string }>("SELECT external_id FROM workspaces ORDER BY id")
      .map((w) => w.external_id);
  const newest = new Set(externalIds(epochs.at(-1)!));
  const externals = new Set(epochs.flatMap(externalIds));

  // All of them first, as a version can name another as its base.
  const ids: Workspaces = new Map();
  const histories = new Map<string, Change<WorkspaceVersion>[]>();
  for (const external of externals) {
    const history = versions<WorkspaceVersion>(
      { name: null, base: null, state: 0 },
      { name: names.get(external), base: bases.get(external), state: states.get(external) },
      (version) => version.name !== null,
    );
    // Rotation shouldn't have left one only in older epochs, but if it did,
    // it's kept, archived, so that runs in it have somewhere to be.
    const last = history.at(-1);
    if (!newest.has(external) && last?.value.state !== WORKSPACE_ARCHIVED) {
      history.push({
        at: last?.at ?? 0,
        by: null,
        value: { ...(last?.value ?? { name: external, base: null }), state: WORKSPACE_ARCHIVED },
      });
    }
    histories.set(external, history);
    // The name column holds nothing of use: see the engine's schema.
    const { id } = sql.get<{ id: number }>(
      "INSERT INTO workspaces (external_id, name, created_at) VALUES (?, ?, ?) RETURNING id",
      external,
      `#${external}`,
      history[0]?.at ?? 0,
    )!;
    ids.set(external, id);
  }
  for (const [external, history] of histories) {
    history.forEach(({ at, by, value }, i) => {
      sql.run(
        `INSERT INTO workspace_versions (workspace_id, version, name, base_id, state, created_at,
           created_by)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        ids.get(external)!,
        i + 1,
        value.name ?? external,
        value.base === null ? null : ids.get(value.base)!,
        value.state,
        at,
        by,
      );
    });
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

export function migrateManifests(sql: NodeSql, epochs: Epoch[], workspaces: Workspaces): number {
  // A manifest's targets, as JSON, by the epoch's id for it: they're shared
  // between workspaces, and versions of a module often go back to one.
  const built = new Map<Epoch, Map<number, string>>();
  const targetsOf = (epoch: Epoch, id: number | null): string | null => {
    if (id === null) return null;
    let cache = built.get(epoch);
    if (!cache) built.set(epoch, (cache = new Map()));
    let targets = cache.get(id);
    if (targets === undefined) {
      targets = JSON.stringify(manifestTargets(epoch, id));
      cache.set(id, targets);
    }
    return targets;
  };
  // A null manifest is the module being removed.
  const history = changes(
    epochs,
    "workspace_manifests",
    "manifest_id",
    (epoch, row) => JSON.stringify([epoch.workspace(row["workspace_id"] as number), row["module"]]),
    (epoch, row) => targetsOf(epoch, row["value"] as number | null),
  );
  let count = 0;
  for (const [key, list] of history) {
    const [workspace, module] = JSON.parse(key) as [string, string];
    const workspaceId = workspaces.get(workspace)!;
    const kept = versions({ targets: null as string | null }, { targets: list }, (v) => v.targets !== null);
    if (kept.length === 0) continue;
    sql.run(
      "INSERT INTO manifests (workspace_id, module, created_at) VALUES (?, ?, ?)",
      workspaceId,
      module,
      kept[0]!.at,
    );
    kept.forEach(({ at, by, value }, i) => {
      sql.run(
        `INSERT INTO manifest_versions (workspace_id, module, version, targets, created_at, created_by)
         VALUES (?, ?, ?, ?, ?, ?)`,
        workspaceId,
        module,
        i + 1,
        value.targets,
        at,
        by,
      );
    });
    if (kept.at(-1)!.value.targets !== null) count++;
  }
  return count;
}

// A manifest's targets, as a worker registers them, which is how the engine
// keeps them.
function manifestTargets(epoch: Epoch, manifestId: number): Obj {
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
  const targets: Obj = {};
  for (const row of db.all<WorkflowRow>(
    `SELECT ${columns} FROM workflows WHERE manifest_id = ? ORDER BY name`,
    manifestId,
  )) {
    targets[row.name] = workflowDefinition(epoch, row);
  }
  return targets;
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

// A pool's definition, as the API gives it, by the epoch's id for it.
function poolDefinition(epoch: Epoch, id: number): Obj {
  const db = epoch.db;
  const optional = (name: string) => `${db.column("pool_definitions", [name])} AS ${name}`;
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
    id,
  )!;
  const modules = db
    .all<{ pattern: string }>(
      "SELECT pattern FROM pool_definition_modules WHERE pool_definition_id = ? ORDER BY rowid",
      id,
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
  return definition;
}

// Each pool's definitions (a null one is it being deleted), and whether it was
// disabled, which Elixir kept apart and which outlasted a deletion. The pools
// there now are returned.
//
// 0.12.0's rotation didn't carry a deletion or a pool's states forward, so from
// then on it ran a deleted pool, and a disabled one as enabled. What the active
// epoch says is what it was running, so where the history ends otherwise, a
// last version says that.
export function migratePools(sql: NodeSql, epochs: Epoch[], workspaces: Workspaces): string[] {
  const byPool = (workspaceColumn: string, nameColumn: string) => (epoch: Epoch, row: Obj) =>
    JSON.stringify([epoch.workspace(row[workspaceColumn] as number), row[nameColumn]]);
  const definitionsIn = (from: Epoch[]) =>
    changes(from, "pools", "pool_definition_id", byPool("workspace_id", "name"), (epoch, row) =>
      row["value"] === null ? null : storedDefinition(poolDefinition(epoch, row["value"] as number)),
    );
  const statesIn = (from: Epoch[]) =>
    changes(from, "pool_states", "state", byPool("workspace_id", "pool_name"), (_, row) =>
      row["value"] === 1 ? 1 : 0,
    );
  const definitions = definitionsIn(epochs);
  const states = statesIn(epochs);
  const active = epochs.slice(-1);
  const activeDefinitions = definitionsIn(active);
  const activeStates = statesIn(active);
  const migrated: string[] = [];
  for (const [key, list] of definitions) {
    const [workspace, name] = JSON.parse(key) as [string, string];
    const workspaceId = workspaces.get(workspace)!;
    const kept = versions(
      { definition: null as string | null, disabled: 0 },
      { definition: list, disabled: states.get(key) },
      (v) => v.definition !== null,
    );
    const running = activeDefinitions.get(key)?.at(-1);
    if (running) {
      const value = { definition: running.value, disabled: activeStates.get(key)?.at(-1)?.value ?? 0 };
      const last = kept.at(-1);
      if (
        (last || value.definition !== null) &&
        (last?.value.definition !== value.definition || last.value.disabled !== value.disabled)
      ) {
        kept.push({ at: Math.max(last?.at ?? 0, running.at), by: null, value });
      }
    }
    if (kept.length === 0) continue;
    sql.run(
      "INSERT INTO pools (workspace_id, name, created_at) VALUES (?, ?, ?)",
      workspaceId,
      name,
      kept[0]!.at,
    );
    // Only a change to the definition is a version. Being enabled or disabled
    // is told of with the version the pool was at, which a change to both at
    // once is the new one. One that's defined after not being starts enabled,
    // unless it's said to be disabled with it (as a state outlasted a
    // deletion).
    let version = 0;
    kept.forEach(({ at, by, value }, i) => {
      const previous = kept[i - 1]?.value;
      if (!previous || previous.definition !== value.definition) {
        version++;
        sql.run(
          `INSERT INTO pool_versions (workspace_id, name, version, definition, created_at, created_by)
           VALUES (?, ?, ?, ?, ?, ?)`,
          workspaceId,
          name,
          version,
          value.definition,
          at,
          by,
        );
      }
      const was = previous?.definition ? previous.disabled : 0;
      if (value.definition !== null && was !== value.disabled) {
        sql.run(
          `INSERT INTO pool_states (workspace_id, name, pool_version, state, created_at, created_by)
           VALUES (?, ?, ?, ?, ?, ?)`,
          workspaceId,
          name,
          version,
          value.disabled,
          at,
          by,
        );
      }
    });
    if (kept.at(-1)!.value.definition !== null) migrated.push(`${workspace}/${name}`);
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
// for how many executions it ran, reusing one that's been brought over live,
// and every change to its state, though not why: Elixir didn't say.
export function migrateWorkers(
  sql: NodeSql,
  epochs: Epoch[],
  workspaces: Workspaces,
  now: number,
): { workers: number; active: number } {
  const externals = new Map<Epoch, Map<number, string>>();
  for (const epoch of epochs) {
    const ids = epoch.db.all<{ id: number; external_id: string }>("SELECT id, external_id FROM workers");
    externals.set(epoch, new Map(ids.map((w) => [w.id, w.external_id])));
  }
  const states = changes(
    epochs,
    "worker_states",
    "state",
    (epoch, row) => externals.get(epoch)!.get(row["worker_id"] as number)!,
    (_, row) => (row["value"] === 2 ? 2 : 0),
  );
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
      session_id: number | null;
      executions: number;
    }>(
      `SELECT w.id, w.external_id, p.workspace_id, p.name AS pool, w.created_at,
         CASE WHEN r.error IS NULL THEN r.created_at END AS started_at, r.error AS start_error,
         (SELECT MIN(created_at) FROM worker_stops WHERE worker_id = w.id) AS stopping_at,
         sr.error AS stop_error, d.created_at AS deactivated_at, d.error, wl.content AS logs,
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
      rows.push({ epoch, workspaces, now, live, states: states.get(w.external_id) ?? [], ...w });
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
    states: Change<number>[];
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
  // From the version of its pool there was when it was launched, as the
  // versions kept aren't one for each of the pool's rows there (see
  // `migratePools`).
  const { id } = sql.get<{ id: number }>(
    `INSERT INTO workers (external_id, workspace_id, pool, session_id, pool_version, started_at,
       start_error, stopping_at, stop_error, deactivated_at, error, logs, created_at)
     VALUES (?, ?, ?, ?,
       (SELECT MAX(version) FROM pool_versions WHERE workspace_id = ? AND name = ?
          AND definition IS NOT NULL AND created_at <= ?),
       ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`,
    w.external_id,
    workspaceId,
    w.pool,
    sessionId,
    workspaceId,
    w.pool,
    w.created_at,
    w.started_at,
    errorText(w.start_error),
    w.stopping_at,
    errorText(w.stop_error),
    w.live ? w.now : w.deactivated_at,
    w.live ? "migrated" : w.error,
    w.logs,
    w.created_at,
  )!;
  // A worker is active until it says otherwise.
  versions({ state: 0 }, { state: w.states }, (v) => v.state !== 0).forEach(({ at, by, value }, i) => {
    sql.run(
      `INSERT INTO worker_states (worker_id, version, state, created_at, created_by)
       VALUES (?, ?, ?, ?, ?)`,
      id,
      i + 1,
      value.state,
      at,
      by,
    );
  });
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
    // Elixir kept only the latest, which is the one version there is to bring.
    for (const row of rows) {
      sql.run(
        "INSERT INTO secrets (name, scope, created_at) VALUES (?, ?, ?)",
        row.name,
        row.workspaces,
        row.created_at,
      );
      sql.run(
        `INSERT INTO secret_versions (name, scope, version, nonce, ciphertext, created_at,
           created_by)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        row.name,
        row.workspaces,
        row.version,
        row.nonce,
        row.ciphertext,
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
