// Workers launched for pools: when to launch them, and how they're watched,
// drained and stopped. Launching is asynchronous, so nothing here launches
// anything itself. A pass decides, and emits effects that the host acts on;
// what comes of them comes back through `launched`, `polled` and `stopped`.
//
// A worker is a row in `workers` and a session for it to connect to, made
// together. Its launch data (what the launcher needs to find it again) is
// written when the launch lands, and everything else that has to survive is
// a column on the row, on its session, or on its pool. When to poll it, and
// when a stop is due again, is only in memory: losing that costs a poll or a
// stop asked twice, which launchers take in their stride.

import type {
  CheckRequest,
  CheckResult,
  Launcher,
  LaunchResult,
  PollResult,
  StopResult,
} from "./host.ts";
import { type Principal, parsePrincipal, principalJson, sessionToken } from "./auth.ts";
import { abandon } from "./lifecycle.ts";
import { POOLS, readDefinition } from "./pools.ts";
import { resolveSecret } from "./secrets.ts";
import { canMeet } from "./tags.ts";
import { sha256, toHex } from "./hash.ts";
import type { Launches, Pool, Queued, Session, State, Tags, Worker, WorkerState } from "./state.ts";
import { targetKey } from "./state.ts";
import { workspaceName } from "./workspaces.ts";
import type { Json } from "./topics.ts";

type Obj = { [key: string]: Json };

export const DEFAULT_ACTIVATION_TIMEOUT_MS = 600_000;
export const DEFAULT_RECONNECTION_TIMEOUT_MS = 30_000;
const SESSION_ID_LENGTH = 12;
const SECRET_LENGTH = 24;

// How long a worker may go unheard from before it's polled, by whether it's
// connected. Polls that fall due within the slack of one another are made
// together, so that a pool's workers share their wakes.
const CONNECTED_POLL_MS = 30_000;
const DISCONNECTED_POLL_MS = 5_000;
const POLL_SLACK_MS = 2_000;
// A poll that hasn't been answered in this long is asked again.
const POLL_TIMEOUT_MS = 120_000;

// How long a ready worker sits idle before it's stopped, unless its pool says.
const DEFAULT_IDLE_TIMEOUT_MS = 5_000;

// The shortest gap between launches for a gradual pool.
const LAUNCH_INTERVAL_MS = 10_000;

// A pool whose launches keep failing backs off, so that a bad image costs one
// attempt every few minutes rather than one every pass. Cleared when one of
// its workers becomes ready.
const BACKOFF_BASE_MS = 5_000;
const BACKOFF_MAX_MS = 300_000;

// How long a pool is held back after its launcher was throttled. Past the
// first few holds a throttle is a limit rather than a burst, so the hold
// doubles, up to the backoff's maximum.
const THROTTLE_HOLD_MS = 5_000;
const THROTTLE_FREE_HOLDS = 2;

// A worker this close to its expiry is given nothing new; one this close is
// drained, and what's sent to it is capped to finish this far before it.
const MIN_REMAINING_MS = 30_000;
const EXPIRY_MARGIN_MS = 10_000;

// A launcher that can't answer a poll isn't evidence that the worker has gone,
// and giving up on a worker abandons what it's running, so failures have to
// persist for this many polls, and this long, before it's deactivated.
const POLL_FAILURE_THRESHOLD = 3;
const POLL_FAILURE_GRACE_MS = 300_000;

// How long a worker told to stop over its connection is given to leave before
// its launcher is asked to stop it, and how long after a failed stop it's
// asked again.
const STOP_GRACE_MS = 30_000;
const STOP_RETRY_MS = 30_000;

// A pool launching on demand is capped unless it says otherwise.
const DEFAULT_DEMAND_MAX_WORKERS = 10;

// The pool topic shows this many of the pool's latest workers.
const TOPIC_WORKERS = 100;

// What a pool leaves unset, by launcher type. A Lambda invocation starts
// quickly, lives at most 15 minutes and can't be stopped from outside, so it's
// launched for waiting work, used once, and let go as soon as it's done.
const POOL_DEFAULTS: { [type: string]: Obj } = {
  lambda: { launchPolicy: "demand", maxExecutions: 1, idleTimeoutMs: 0, maxDurationMs: 900_000 },
};

const LAUNCHER_DEFAULTS: { [type: string]: Obj } = {
  lambda: { concurrency: 1 },
};

const STATES: { [code: number]: WorkerState } = { 0: "active", 2: "draining" };
const STATE_CODES: { [state in WorkerState]: number } = { active: 0, draining: 2 };

const isObj = (value: unknown): value is Obj =>
  typeof value === "object" && value !== null && !Array.isArray(value);

// Pools

interface PoolRow {
  workspace_id: number;
  name: string;
  version: number;
  definition: string;
  disabled: number;
  launches: string | null;
}

function cache(state: State, row: PoolRow): void {
  let pools = state.pools.get(row.workspace_id);
  if (!pools) state.pools.set(row.workspace_id, (pools = new Map()));
  pools.set(row.name, {
    workspaceId: row.workspace_id,
    name: row.name,
    version: row.version,
    definition: readDefinition(row.definition),
    disabled: row.disabled === 1,
    launches: row.launches ? (JSON.parse(row.launches) as Launches) : {},
    launchedAt: pools.get(row.name)?.launchedAt ?? null,
    undeclared: pools.get(row.name)?.undeclared ?? new Map(),
  });
}

// After a pool has been saved, deleted, enabled or disabled.
export function refreshPool(state: State, workspaceId: number, name: string): void {
  const row = state.sql.get<PoolRow>(
    `${POOLS} WHERE p.workspace_id = ? AND p.name = ?`,
    workspaceId,
    name,
  );
  if (row) return cache(state, row);
  const pools = state.pools.get(workspaceId);
  pools?.delete(name);
  if (pools?.size === 0) state.pools.delete(workspaceId);
}

const poolOf = (state: State, worker: Worker) =>
  state.pools.get(worker.workspaceId)?.get(worker.pool);

// The pool that how a worker fares says something of: none for one that's
// been retired, which was launched as the pool no longer is. So an old
// worker's failure doesn't back off a pool that's been put right, nor its
// becoming ready clear the failures of one that hasn't.
const poolFor = (state: State, worker: Worker) => (worker.retired ? undefined : poolOf(state, worker));

const launcherIn = (definition: Obj): Obj | null =>
  isObj(definition["launcher"]) ? definition["launcher"] : null;

const launcherOf = (pool: Pool): Obj | null => launcherIn(pool.definition);

// One of a pool's lifecycle settings, as the pool has it, or as its launcher
// type defaults it.
function poolSetting(pool: Pool, key: string): Json | undefined {
  const value = pool.definition[key];
  if (value !== undefined && value !== null) return value;
  const type = launcherOf(pool)?.["type"];
  const fallback = typeof type === "string" ? POOL_DEFAULTS[type]?.[key] : undefined;
  if (fallback !== undefined) return fallback;
  if (key === "launchPolicy") return "gradual";
  if (key === "maxWorkers" && poolSetting(pool, "launchPolicy") === "demand") {
    return DEFAULT_DEMAND_MAX_WORKERS;
  }
  return undefined;
}

function launcherSetting(launcher: Obj, key: string): Json | undefined {
  const value = launcher[key];
  if (value !== undefined && value !== null) return value;
  return LAUNCHER_DEFAULTS[launcher["type"] as string]?.[key];
}

// The longest execution timeout a pool takes: what it sets, or else its type's
// default, but no more than its workers are known to live for, less the end of
// their life in which they're given nothing.
function maxDurationMs(pool: Pool): number | undefined {
  const set = pool.definition["maxDurationMs"];
  if (typeof set === "number") return set;
  const limits = [poolSetting(pool, "maxDurationMs") as number | undefined];
  const { lifetimeMs } = pool.launches;
  if (lifetimeMs !== undefined) limits.push(lifetimeMs - MIN_REMAINING_MS);
  const defined = limits.filter((l): l is number => l !== undefined);
  return defined.length > 0 ? Math.min(...defined) : undefined;
}

// An execution with no timeout isn't kept off: it's capped at what's left of
// its worker instead.
function withinMaxDuration(pool: Pool, timeoutMs: number | undefined): boolean {
  const max = maxDurationMs(pool);
  return max === undefined || !timeoutMs || timeoutMs <= max;
}

// A pool's modules are what its workers are started with, so a name covers
// its submodules, and none at all is everything.
function hostsModule(pool: Pool, module: string): boolean {
  const modules = (pool.definition["modules"] ?? []) as string[];
  return (
    modules.length === 0 || modules.some((name) => name === module || module.startsWith(`${name}.`))
  );
}

function poolMatches(pool: Pool, requires: Tags): boolean {
  const provides = (pool.definition["provides"] ?? {}) as Tags;
  const accepts = (pool.definition["accepts"] ?? {}) as Tags;
  return canMeet(provides, accepts, requires);
}

function saveLaunches(state: State, pool: Pool, launches: Launches): void {
  const failing = JSON.stringify(failingValue(pool));
  pool.launches = launches;
  state.sql.run(
    "UPDATE pools SET launches = ? WHERE workspace_id = ? AND name = ?",
    JSON.stringify(launches),
    pool.workspaceId,
    pool.name,
  );
  // (A throttle's hold, or how long its workers live, isn't shown.)
  if (JSON.stringify(failingValue(pool)) !== failing) state.touchPool(pool.workspaceId, pool.name);
}

const backoffMs = (failures: number) =>
  Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2 ** Math.min(failures - 1, 16));

// The backoff is for how long a pool has been failing, not how many of its
// workers failed at once: the launches of one pass fail together, so a
// failure that lands while the pool is already backing off is part of the
// one that started it.
function recordFailure(state: State, pool: Pool | undefined, error: string): void {
  if (!pool) return;
  const now = state.now();
  const { failures = 0, failedAt = 0, lifetimeMs } = pool.launches;
  if (failures > 0 && now < failedAt + backoffMs(failures)) return;
  saveLaunches(state, pool, { failures: failures + 1, failedAt: now, error, lifetimeMs });
}

// How a pool's launches are failing, as its topics say: how many times
// running, what the latest was, and when it's next tried. Null for one that
// isn't, which is every pool that has launched a worker that became ready
// since it last failed.
function failingValue(pool: Pool): Obj | null {
  const { failures = 0, failedAt = 0, error } = pool.launches;
  if (failures === 0) return null;
  return { failures, error: error ?? null, retryAt: failedAt + backoffMs(failures) };
}

export function poolFailing(state: State, workspaceId: number, name: string): Obj | null {
  const pool = state.pools.get(workspaceId)?.get(name);
  return pool ? failingValue(pool) : null;
}

// Throttling says nothing's wrong with the pool, only that the launcher wants
// fewer requests. The launches of one pass are throttled together, so only
// the first to land while the pool isn't held grows the hold.
function recordThrottled(state: State, pool: Pool | undefined): void {
  if (!pool) return;
  const now = state.now();
  if (now < (pool.launches.holdUntil ?? 0)) return;
  const throttles = (pool.launches.throttles ?? 0) + 1;
  const doublings = Math.min(Math.max(0, throttles - THROTTLE_FREE_HOLDS), 16);
  const holdMs = Math.min(BACKOFF_MAX_MS, THROTTLE_HOLD_MS * 2 ** doublings);
  saveLaunches(state, pool, { ...pool.launches, throttles, holdUntil: now + holdMs });
}

// A pool that has produced a working worker has nothing to back off from.
function clearFailures(state: State, pool: Pool | undefined): void {
  if (!pool) return;
  const { failures, throttles, lifetimeMs } = pool.launches;
  if (failures === undefined && throttles === undefined) return;
  saveLaunches(state, pool, lifetimeMs === undefined ? {} : { lifetimeMs });
}

// A pool that's been changed, or enabled, may well have been put right, so
// it's tried again at once rather than left to wait out its failures.
export function forgetFailures(state: State, workspaceId: number, name: string): void {
  const pool = state.pools.get(workspaceId)?.get(name);
  // Nor is it left to wait out the time since it last launched one, or to
  // hold off from what its workers came up without.
  if (pool) {
    pool.launchedAt = null;
    pool.undeclared.clear();
  }
  clearFailures(state, pool);
}

// A pool launches for what it hosts, which it knows by module, and a worker
// can come up without a target in one: its code is older than the manifest, or
// its image hasn't the module. That worker doesn't take what it was launched
// for, and left at that the pool would launch another, and another. So the
// pool holds off launching for the target, for longer each time, as it does
// when a launch fails. It's for that target alone: the worker is a good one
// for the rest of what the pool hosts.
function noteDeclared(state: State, pool: Pool, session: Session): void {
  const now = state.now();
  let changed = false;
  for (const key of [...pool.undeclared.keys()]) {
    if (session.targets.has(key)) changed = pool.undeclared.delete(key) || changed;
  }
  for (const queue of state.queues.values()) {
    const head = queue[0];
    if (!head || head.workspaceId !== pool.workspaceId) continue;
    const key = targetKey(head.workspaceId, head.module, head.target);
    if (session.targets.has(key) || undeclaredUntil(pool, key) > now) continue;
    if (!hostsModule(pool, head.module)) continue;
    if (!poolMatches(pool, head.options.effectiveRequires ?? {})) continue;
    pool.undeclared.set(key, { count: (pool.undeclared.get(key)?.count ?? 0) + 1, at: now });
    changed = true;
  }
  // The queue says so.
  if (changed) state.touchWorkers(pool.workspaceId, pool.name);
}

// Until when a pool is holding off launching for a target, if it is.
function undeclaredUntil(pool: Pool, key: string): number {
  const missed = pool.undeclared.get(key);
  return missed ? missed.at + backoffMs(missed.count) : -Infinity;
}

// Sessions

// A session for a worker to connect to: one made through the API, or one made
// for a worker being launched.
export function openSession(
  state: State,
  workspaceId: number,
  provides: Tags,
  accepts: Tags,
  // Who's asking, which isn't whoever's operation it happens in: a pool's
  // worker is the engine's own, whatever led to its launch.
  createdBy: Principal | null,
): { session: Session; token: string } {
  const externalId = state.generateId("", "sessions", SESSION_ID_LENGTH);
  const secret = state.randomId(SECRET_LENGTH);
  const secretHash = sha256(secret);
  const now = state.now();
  const { id } = state.sql.get<{ id: number }>(
    `INSERT INTO sessions (external_id, secret_hash, workspace_id, provides, accepts,
       activation_timeout_ms, reconnection_timeout_ms, created_at, created_by)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`,
    externalId,
    secretHash,
    workspaceId,
    JSON.stringify(provides),
    JSON.stringify(accepts),
    DEFAULT_ACTIVATION_TIMEOUT_MS,
    DEFAULT_RECONNECTION_TIMEOUT_MS,
    now,
    principalJson(createdBy),
  )!;
  state.used++;
  const session: Session = {
    id,
    externalId,
    secretHash,
    workspaceId,
    provides,
    accepts,
    targets: new Set(),
    concurrency: 0,
    draining: false,
    conn: null,
    running: new Map(),
    executions: 0,
    ordinals: new Map(),
    seenWrittenAt: 0,
    expiresAt: now + DEFAULT_ACTIVATION_TIMEOUT_MS,
    reconnectionTimeoutMs: DEFAULT_RECONNECTION_TIMEOUT_MS,
    lastSeenAt: now,
    checkAt: null,
    workerId: null,
    createdBy,
    activated: false,
    declared: false,
    readyDeadline: null,
    idleAt: now,
  };
  state.addSession(session);
  return { session, token: sessionToken(state.config, externalId, secret) };
}

// Whether a session has ever been in a position to take work: it connected,
// and said what it can run. Until then, not running anything says nothing
// about it being surplus.
const ready = (session: Session) => session.activated && session.declared;

const workerOf = (state: State, session: Session) =>
  session.workerId === null ? undefined : state.fleet.get(session.workerId);

const sessionOf = (state: State, worker: Worker) =>
  worker.sessionId === null ? undefined : state.sessions.get(worker.sessionId);

function spent(pool: Pool | undefined, session: Session): boolean {
  const max = pool && poolSetting(pool, "maxExecutions");
  return typeof max === "number" && session.executions >= max;
}

function idleTimeoutMs(state: State, worker: Worker): number {
  const pool = poolOf(state, worker);
  const timeout = pool && poolSetting(pool, "idleTimeoutMs");
  return typeof timeout === "number" && timeout >= 0 ? timeout : DEFAULT_IDLE_TIMEOUT_MS;
}

// Whether a session may be given this execution, as far as its worker goes. A
// launched worker can connect before its launch has landed, and isn't given
// anything until it has, as only then is its expiry known.
export function workerTakes(
  state: State,
  session: Session,
  queued: Pick<Queued, "options">,
  now: number,
): boolean {
  if (session.workerId === null) return true;
  const worker = state.fleet.get(session.workerId);
  if (!worker || worker.state !== "active" || worker.data === null) return false;
  if (worker.expiresAt !== null && worker.expiresAt - now < MIN_REMAINING_MS) return false;
  const pool = poolOf(state, worker);
  if (!pool) return false;
  return !pool.disabled && !spent(pool, session) && withinMaxDuration(pool, queued.options.timeoutMs);
}

// The timeout an execution is sent with: its own, but never past what's left
// of a worker that will be ended at a known time, so that it times out in the
// worker, cleanly, rather than going down with it.
export function cappedTimeoutMs(state: State, session: Session, timeoutMs: number, now: number) {
  const worker = workerOf(state, session);
  if (!worker || worker.expiresAt === null) return timeoutMs;
  const remaining = Math.max(1, worker.expiresAt - EXPIRY_MARGIN_MS - now);
  return timeoutMs ? Math.min(timeoutMs, remaining) : remaining;
}

// A session's count of executions is only for display, and written lazily,
// except where its pool limits it: losing the count there would let a worker
// take more than it's allowed.
export function assigned(state: State, session: Session): void {
  const worker = workerOf(state, session);
  if (!worker) return;
  const pool = poolOf(state, worker);
  if (pool && poolSetting(pool, "maxExecutions") !== undefined) {
    state.sql.run("UPDATE sessions SET executions = ? WHERE id = ?", session.executions, session.id);
  }
}

// A session's last execution has ended. Its idle timeout runs from now, which
// has to survive losing memory if there's a timeout to wait out.
export function idled(state: State, session: Session): void {
  const now = state.now();
  session.idleAt = now;
  const worker = workerOf(state, session);
  if (!worker || worker.state !== "active") return;
  if (spent(poolOf(state, worker), session) || idleTimeoutMs(state, worker) === 0) return;
  state.sql.run("UPDATE sessions SET idle_at = ? WHERE id = ?", now, session.id);
}

// The worker has said what it can run, so it's ready, and the deadline for
// saying so no longer applies, even if it declared nothing.
export function declared(state: State, session: Session): void {
  session.declared = true;
  session.readyDeadline = null;
  session.idleAt = state.now();
  const worker = workerOf(state, session);
  if (!worker) return;
  const pool = poolFor(state, worker);
  clearFailures(state, pool);
  // One that's draining says nothing about those that will take its place.
  if (pool && worker.state === "active") noteDeclared(state, pool, session);
}

// A worker that has connected but not said what it can run is given until a
// deadline to do so, after which it's broken rather than idle.
export function activated(state: State, session: Session): void {
  session.activated = true;
  if (!session.declared) session.readyDeadline = state.now() + DEFAULT_ACTIVATION_TIMEOUT_MS;
}

// Loading

interface WorkerRow {
  id: number;
  external_id: string;
  workspace_id: number;
  pool: string;
  session_id: number | null;
  state: number;
  reason: string | null;
  data: string | null;
  // The pool as it was when the worker was launched.
  definition: string | null;
  expires_at: number | null;
  signalled_at: number | null;
  stop_requested_at: number | null;
  detail: string | null;
  created_at: number;
}

// A worker's state, as its latest change has it, for a query of `workers w`.
const WORKER_STATE = `COALESCE((SELECT state FROM worker_states WHERE worker_id = w.id
  ORDER BY version DESC LIMIT 1), 0)`;
const WORKER_REASON = `(SELECT reason FROM worker_states WHERE worker_id = w.id
  ORDER BY version DESC LIMIT 1)`;

// After the sessions: pools, and every worker that's still active.
export function loadFleet(state: State): void {
  state.pools.clear();
  state.fleet.clear();
  state.workerIds.clear();
  state.nextLaunchAt = null;
  for (const row of state.sql.all<PoolRow>(POOLS)) {
    cache(state, row);
  }
  for (const row of state.sql.all<WorkerRow>(
    `SELECT id, external_id, workspace_id, pool, session_id, ${WORKER_STATE} AS state,
       ${WORKER_REASON} AS reason, data,
       (SELECT definition FROM pool_versions WHERE workspace_id = w.workspace_id
          AND name = w.pool AND version = w.pool_version) AS definition,
       expires_at, signalled_at, stop_requested_at, detail, created_at
     FROM workers w WHERE deactivated_at IS NULL`,
  )) {
    const session = row.session_id === null ? undefined : state.sessions.get(row.session_id);
    if (session) session.workerId = row.id;
    const worker: Worker = {
      id: row.id,
      externalId: row.external_id,
      workspaceId: row.workspace_id,
      pool: row.pool,
      createdAt: row.created_at,
      sessionId: session ? session.id : null,
      state: STATES[row.state] ?? "active",
      retired: row.reason !== null && (RETIRING as readonly string[]).includes(row.reason),
      data: row.data === null ? null : JSON.parse(row.data),
      launcher: row.definition === null ? null : launcherIn(readDefinition(row.definition)),
      expiresAt: row.expires_at,
      signalledAt: row.signalled_at,
      stopRequested: row.stop_requested_at !== null,
      stopRetryAt: row.signalled_at === null ? null : row.signalled_at + STOP_GRACE_MS,
      stopping: false,
      lastPollAt: null,
      pollingSince: null,
      pollFailures: 0,
      firstPollFailureAt: null,
      detail: row.detail,
      lostError:
        row.session_id !== null && !session && row.data !== null
          ? lostReason(state, row.session_id)
          : null,
    };
    state.fleet.set(worker.id, worker);
    state.workerIds.set(worker.externalId, worker.id);
  }
}

// Why a worker whose session has expired is given up on, if it never got as
// far as being ready: it never connected, or went before saying what it can
// run. Null for one that was ready, which is stopped as any other would be.
function lostReason(state: State, sessionId: number): string | null {
  const row = state.sql.get<{ activated_at: number | null; target_set_id: number | null }>(
    "SELECT activated_at, target_set_id FROM sessions WHERE id = ?",
    sessionId,
  );
  if (!row || row.target_set_id !== null) return null;
  return row.activated_at === null ? "not_connected" : "disconnected";
}

// Launching

function uuid(state: State): string {
  const bytes = state.host.random(16);
  bytes[6] = (bytes[6]! & 0x0f) | 0x40;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = toHex(bytes);
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

type Resolved = { ok: Launcher } | { error: string; detail: string; reason: string };

// Whom a launcher is acting for, as a host with an identity of its own says it
// in a token: what a role's trust policy is written against, so it's by name.
// Neither name can have a colon in it.
const launcherSubject = (workspace: string, pool: string) =>
  `workspace:${workspace}:pool:${pool}`;

// The launcher config with its secrets' values, for one call and then
// forgotten. A secret that doesn't resolve fails as the launcher would have.
function resolveLauncher(
  state: State,
  workspaceId: number,
  pool: string,
  config: Obj | null,
): Resolved {
  if (!config) return { error: "launch_no_launcher", detail: "", reason: "no_launcher" };
  // A pool can't be saved with one here, so this is one that was already: it
  // isn't used, as that's the engine being sent wherever the pool says.
  if (config["endpoint"] !== undefined && state.config.launcherEndpoints === false) {
    return {
      error: "launch_endpoint_unsupported",
      detail: "The pool's endpoint can't be used on this engine",
      reason: "endpoint_unsupported",
    };
  }
  // Nor with this, which was how AWS credentials were named. Without them the
  // engine's own would be used, which could be for another account.
  if (config["credentialsSecret"] !== undefined) {
    return {
      error: "launch_credentials_unsupported",
      detail: "credentialsSecret has been replaced by credentialsSecrets",
      reason: "credentials_unsupported",
    };
  }
  const workspace = workspaceName(state, workspaceId) ?? "";
  const launcher: Launcher = {
    ...(config as Launcher),
    subject: launcherSubject(workspace, pool),
  };
  const read = (name: string): { value: string } | Resolved => {
    const found = resolveSecret(state, workspace, name);
    if (found === "not_found") {
      return {
        error: "launch_secret_missing",
        detail: `Secret not found: ${name}`,
        reason: `secret_missing:${name}`,
      };
    }
    if (found === "undecryptable") return invalidSecret(name);
    if (found === "no_secret") {
      return {
        error: "launch_secret_missing",
        detail: "Secrets need COFLUX_SECRET to be configured",
        reason: "no_secret",
      };
    }
    return found;
  };
  if (typeof config["tokenSecret"] === "string") {
    const found = read(config["tokenSecret"]);
    if (!("value" in found)) return found;
    launcher.token = found.value;
  }
  if (isObj(config["credentialsSecrets"])) {
    const names = config["credentialsSecrets"];
    const accessKeyId = read(names["accessKeyId"] as string);
    if (!("value" in accessKeyId)) return accessKeyId;
    const secretAccessKey = read(names["secretAccessKey"] as string);
    if (!("value" in secretAccessKey)) return secretAccessKey;
    launcher.credentials = { accessKeyId: accessKeyId.value, secretAccessKey: secretAccessKey.value };
  }
  if (isObj(config["envSecrets"])) {
    const env: { [name: string]: string } = { ...(isObj(config["env"]) ? config["env"] : {}) } as {
      [name: string]: string;
    };
    for (const [variable, name] of Object.entries(config["envSecrets"])) {
      const found = read(name as string);
      if (!("value" in found)) return found;
      env[variable] = found.value;
    }
    launcher["env"] = env;
  }
  return { ok: launcher };
}

const invalidSecret = (name: string): Resolved => ({
  error: "launch_secret_invalid",
  detail: `Secret can't be used: ${name}`,
  reason: `secret_invalid:${name}`,
});

// Where a pool's workers connect to.
const engineHostOf = (state: State, launcher: Obj | Launcher): string =>
  typeof launcher["engineHost"] === "string"
    ? launcher["engineHost"]
    : (state.config.engineHost ?? "localhost:7777");

// What a launched worker needs to connect, plus the pool's own environment.
// Without a token for one that's only being checked.
function launchEnv(state: State, workspace: string, token: string | null, launcher: Launcher) {
  const env: { [name: string]: string } = {
    COFLUX_HOST: engineHostOf(state, launcher),
    COFLUX_WORKSPACE: workspace,
  };
  if (token !== null) env["COFLUX_SESSION"] = token;
  if (state.config.project) env["COFLUX_PROJECT"] = state.config.project;
  if (Array.isArray(launcher["adapter"])) {
    env["COFLUX_WORKER_ADAPTER"] = (launcher["adapter"] as string[]).join(",");
  }
  const concurrency = launcherSetting(launcher as Obj, "concurrency");
  if (typeof concurrency === "number") env["COFLUX_WORKER_CONCURRENCY"] = String(concurrency);
  if (typeof launcher["engineSecure"] === "boolean") {
    env["COFLUX_SECURE"] = String(launcher["engineSecure"]);
  }
  if (isObj(launcher["env"])) Object.assign(env, launcher["env"]);
  return env;
}

// A pool with no modules hosts everything, and its workers have to be told so
// rather than left to whatever their working directory configures.
function workerArgs(pool: Pool): string[] {
  const modules = (pool.definition["modules"] ?? []) as string[];
  return modules.length === 0 ? ["--all-modules"] : modules;
}

// A worker for a pool, with a session for it to connect to, and its launch.
function launch(state: State, pool: Pool): void {
  const now = state.now();
  const provides = (pool.definition["provides"] ?? {}) as Tags;
  const accepts = (pool.definition["accepts"] ?? {}) as Tags;
  const { session, token } = openSession(state, pool.workspaceId, provides, accepts, null);
  const externalId = uuid(state);
  const launcher = launcherOf(pool);
  const { id } = state.sql.get<{ id: number }>(
    `INSERT INTO workers (external_id, workspace_id, pool, session_id, pool_version, created_at)
     VALUES (?, ?, ?, ?, ?, ?) RETURNING id`,
    externalId,
    pool.workspaceId,
    pool.name,
    session.id,
    pool.version,
    now,
  )!;
  const worker: Worker = {
    id,
    externalId,
    workspaceId: pool.workspaceId,
    pool: pool.name,
    createdAt: now,
    sessionId: session.id,
    state: "active",
    retired: false,
    data: null,
    launcher,
    expiresAt: null,
    signalledAt: null,
    stopRequested: false,
    stopRetryAt: null,
    stopping: false,
    lastPollAt: null,
    pollingSince: null,
    pollFailures: 0,
    firstPollFailureAt: null,
    detail: null,
    lostError: null,
  };
  session.workerId = id;
  state.fleet.set(id, worker);
  state.workerIds.set(externalId, id);
  state.touchWorkers(pool.workspaceId, pool.name);
  const resolved = resolveLauncher(state, pool.workspaceId, pool.name, launcher);
  if ("error" in resolved) {
    land(state, worker, { ok: false, error: resolved.error, detail: resolved.detail || null });
    return;
  }
  const workspace = workspaceName(state, pool.workspaceId) ?? "";
  state.effects.push({
    type: "launch",
    worker: externalId,
    pool: pool.name,
    launcher: resolved.ok,
    env: launchEnv(state, workspace, token, resolved.ok),
    args: workerArgs(pool),
  });
}

const findWorker = (state: State, externalId: string) => {
  const id = state.workerIds.get(externalId);
  return id === undefined ? undefined : state.fleet.get(id);
};

// False if the worker was deactivated while its launch was under way. Nothing
// will connect to what was started, and only the host knows how to reach it.
export function launched(state: State, externalId: string, result: LaunchResult): boolean {
  const worker = findWorker(state, externalId);
  if (!worker) return !result.ok;
  if (worker.data === null) land(state, worker, result);
  return true;
}

function land(state: State, worker: Worker, result: LaunchResult): void {
  const now = state.now();
  const pool = poolFor(state, worker);
  if (!result.ok) {
    state.sql.run(
      "UPDATE workers SET started_at = ?, start_error = ? WHERE id = ?",
      now,
      result.error,
      worker.id,
    );
    // Deactivating takes the worker, which is the pool's only record of having
    // tried, so the failure is counted first.
    if (result.error === "launch_throttled") recordThrottled(state, pool);
    else recordFailure(state, pool, result.error);
    deactivate(state, worker, result.error, result.detail ?? null);
    return;
  }
  const expiresAt = result.expiresAt ?? null;
  if (pool) pool.launchedAt = Math.max(pool.launchedAt ?? 0, worker.createdAt);
  worker.data = result.data ?? {};
  worker.expiresAt = expiresAt;
  state.sql.run(
    "UPDATE workers SET data = ?, expires_at = ?, started_at = ? WHERE id = ?",
    JSON.stringify(worker.data),
    expiresAt,
    now,
    worker.id,
  );
  // How long its workers live for keeps work they couldn't finish off the pool.
  if (pool && expiresAt !== null) {
    const lifetimeMs = expiresAt - (result.launchedAt ?? worker.createdAt);
    if (pool.launches.lifetimeMs !== lifetimeMs) {
      saveLaunches(state, pool, { ...pool.launches, lifetimeMs });
    }
  }
  state.touchWorkers(worker.workspaceId, worker.pool);
}

// Retires a worker: no more work, no more polling, and its session gone, so
// that nothing can reconnect to it. Reaching it twice is nothing to do.
function deactivate(state: State, worker: Worker, error: string | null, logs: string | null) {
  if (!state.fleet.delete(worker.id)) return;
  state.workerIds.delete(worker.externalId);
  const now = state.now();
  state.sql.run(
    "UPDATE workers SET deactivated_at = ?, error = ?, logs = ? WHERE id = ?",
    now,
    error,
    logs || null,
    worker.id,
  );
  const session = sessionOf(state, worker);
  if (session) {
    state.sql.run(
      "UPDATE sessions SET expired_at = ?, secret_hash = '', executions = ? WHERE id = ?",
      now,
      session.executions,
      session.id,
    );
    if (session.conn !== null) {
      state.workers.delete(session.conn);
      state.close(session.conn, "session_invalid");
      session.conn = null;
    }
    abandon(state, session);
    state.removeSession(session);
  }
  state.touchWorkers(worker.workspaceId, worker.pool);
}

// Checking

// How long a check's result is kept for the request that asked for it, which
// makes it straight away, unless it's lost.
const CHECK_TTL_MS = 60_000;

// Launchers that run workers somewhere else, which can't reach an engine on
// this machine's loopback address.
const REMOTE_LAUNCHERS = new Set(["ecs", "lambda", "kubernetes"]);

// What the engine can see is wrong with a pool without asking its launcher.
export type CheckWarning = { code: string; detail?: string };

// Checking a pool: the launch its launcher is asked about, under a key for its
// result, or the result already, for one that can't get as far as asking.
export type PoolCheck = { warnings: CheckWarning[] } & (
  | { key: string; request: CheckRequest }
  | { result: CheckResult }
);

// Undefined for a pool there isn't.
export function poolCheck(state: State, workspaceId: number, name: string): PoolCheck | undefined {
  const pool = state.pools.get(workspaceId)?.get(name);
  return pool && definitionCheck(state, workspaceId, name, pool.definition, pool.disabled);
}

// The check of a pool as it is, or as a save would leave it. The key changes
// with the definition, so that a result is only for the pool as it was checked.
export function definitionCheck(
  state: State,
  workspaceId: number,
  name: string,
  definition: Obj,
  disabled: boolean,
): PoolCheck {
  const pool: Pool = {
    workspaceId,
    name,
    version: 0,
    definition,
    disabled,
    launches: {},
    launchedAt: null,
    undeclared: new Map(),
  };
  const warnings = checkWarnings(state, pool);
  const resolved = resolveLauncher(state, workspaceId, name, launcherOf(pool));
  if ("error" in resolved) {
    return { warnings, result: { ok: false, error: resolved.error, detail: resolved.detail || null } };
  }
  const workspace = workspaceName(state, workspaceId) ?? "";
  const key = `${workspaceId}\0${name}\0${sha256(JSON.stringify(pool.definition))}`;
  return {
    warnings,
    key,
    request: {
      pool: name,
      launcher: resolved.ok,
      env: launchEnv(state, workspace, null, resolved.ok),
      args: workerArgs(pool),
    },
  };
}

function checkWarnings(state: State, pool: Pool): CheckWarning[] {
  const warnings: CheckWarning[] = [];
  if (pool.disabled) warnings.push({ code: "pool_disabled" });
  const launcher = launcherOf(pool);
  const type = launcher?.["type"];
  if (launcher && typeof type === "string" && REMOTE_LAUNCHERS.has(type)) {
    const host = engineHostOf(state, launcher);
    if (/^(localhost|127\.|\[::1\])/i.test(host)) {
      warnings.push({ code: "engine_host_local", detail: host });
    }
  }
  return warnings;
}

// The host has made a check.
export function checked(state: State, key: string, result: CheckResult): void {
  const now = state.now();
  for (const other of state.checks.keys()) {
    if (!hasCheck(state, other)) state.checks.delete(other);
  }
  state.checks.set(key, { result, at: now });
}

// Whether there's a result waiting that's recent enough to use.
export function hasCheck(state: State, key: string): boolean {
  const entry = state.checks.get(key);
  return entry !== undefined && state.now() - entry.at <= CHECK_TTL_MS;
}

// A check's result, for the request that asked for it, which has it once.
export function takeCheck(state: State, key: string): CheckResult | undefined {
  const entry = hasCheck(state, key) ? state.checks.get(key) : undefined;
  state.checks.delete(key);
  return entry?.result;
}

// The pass

// Why a worker's state changed: someone asked, or else why the engine drained it.
type StateReason =
  | "requested"
  | "idle"
  | "expiring"
  | "spent"
  | "disabled"
  | "removed"
  | "replaced"
  | "restarted";

// The reasons that take a worker out of service for what its pool now is.
const RETIRING = ["replaced", "restarted", "removed"] as const;

// Appended, as each change to a worker's state is (see the schema).
function setWorkerState(
  state: State,
  worker: Worker,
  value: WorkerState,
  reason: StateReason,
): void {
  // Retiring one that's already draining (asked for, or idle) is still a
  // change: it's then not the pool's as it is.
  const retiring = (RETIRING as readonly string[]).includes(reason);
  if (worker.state === value && (!retiring || worker.retired)) return;
  worker.state = value;
  worker.retired = retiring;
  state.sql.run(
    `INSERT INTO worker_states (worker_id, version, state, reason, created_at, created_by)
     VALUES (?, (SELECT COALESCE(MAX(version), 0) + 1 FROM worker_states WHERE worker_id = ?),
       ?, ?, ?, ?)`,
    worker.id,
    worker.id,
    STATE_CODES[value],
    reason,
    state.now(),
    principalJson(state.actor),
  );
  state.touchWorkers(worker.workspaceId, worker.pool);
}

const expiring = (worker: Worker, now: number) =>
  worker.expiresAt !== null && now >= worker.expiresAt - EXPIRY_MARGIN_MS;

function nextPollAt(worker: Worker, session: Session | undefined): number {
  if (worker.pollingSince !== null) return worker.pollingSince + POLL_TIMEOUT_MS;
  if (worker.lastPollAt === null) return -Infinity;
  return worker.lastPollAt + (session?.conn ? CONNECTED_POLL_MS : DISCONNECTED_POLL_MS);
}

// When an active worker is due to be drained: once it's about to be ended;
// as soon as it's idle, ready or not, if its pool has been disabled or
// removed; and, once it's ready, as soon as it's idle and spent, or idle for
// its pool's timeout.
function drainAt(state: State, worker: Worker, session: Session | undefined): number {
  if (worker.state !== "active" || worker.data === null || !session) return Infinity;
  const end = worker.expiresAt === null ? Infinity : worker.expiresAt - EXPIRY_MARGIN_MS;
  if (session.running.size > 0) return end;
  const pool = poolOf(state, worker);
  if (!pool || pool.disabled) return -Infinity;
  if (!ready(session)) return end;
  if (spent(pool, session)) return -Infinity;
  return Math.min(end, session.idleAt + idleTimeoutMs(state, worker));
}

// Which of `drainAt`'s reasons it is, once it's due.
function drainReason(state: State, worker: Worker, session: Session, now: number): StateReason {
  if (expiring(worker, now)) return "expiring";
  const pool = poolOf(state, worker);
  if (!pool) return "removed";
  if (pool.disabled) return "disabled";
  return spent(pool, session) ? "spent" : "idle";
}

// When a stop is next due, if one could be: a worker that's lost its session
// has nothing to drain, and one that's draining is stopped once it's done.
function stopAt(worker: Worker, session: Session | undefined): number {
  if (worker.data === null || worker.stopRequested || worker.stopping) return Infinity;
  if (session && (worker.state !== "draining" || session.running.size > 0)) return Infinity;
  return worker.stopRetryAt ?? -Infinity;
}

// Watches, drains and stops the workers, and launches what the pools want.
// True if it took a session away, which can have put work back in a queue.
export function runFleet(state: State): boolean {
  if (state.fleet.size === 0 && state.pools.size === 0) {
    state.nextLaunchAt = null;
    return false;
  }
  const now = state.now();
  const before = state.sessions.size;
  for (const worker of [...state.fleet.values()]) sweep(state, worker, now);
  const removed = state.sessions.size < before;
  planLaunches(state, now);
  return removed;
}

function sweep(state: State, worker: Worker, now: number): void {
  let session = sessionOf(state, worker);
  if (!session && worker.sessionId !== null) {
    // A worker that never became ready (one that couldn't reach the engine,
    // or was never scheduled) counts against its pool, as a failed launch
    // would, and is stopped as a failure, however cleanly it then exits.
    if (worker.data !== null) {
      worker.lostError = lostReason(state, worker.sessionId);
      if (worker.lostError) recordFailure(state, poolFor(state, worker), worker.lostError);
    }
    worker.sessionId = null;
    state.touchWorkers(worker.workspaceId, worker.pool);
  }
  // A worker that connected and never said what it can run is broken, a bad
  // command or working directory typically, and counts against its pool as a
  // failed launch would.
  if (session?.readyDeadline != null && now > session.readyDeadline) {
    recordFailure(state, poolFor(state, worker), "no_targets");
    return deactivate(state, worker, "no_targets", null);
  }
  if (worker.data === null) {
    // The launch never landed: the host lost it. Once nothing could still be
    // starting, it's given up on.
    if (!session || now >= worker.createdAt + DEFAULT_ACTIVATION_TIMEOUT_MS) {
      deactivate(state, worker, "launch_incomplete", null);
    }
    return;
  }
  if (now >= nextPollAt(worker, session) - POLL_SLACK_MS) poll(state, worker, now);
  if (now >= drainAt(state, worker, session)) {
    setWorkerState(state, worker, "draining", drainReason(state, worker, session!, now));
  }
  if (now < stopAt(worker, session)) return;
  // Asked over its own connection first, and of its launcher only if it isn't
  // connected or hasn't gone within the grace. So a worker leaves cleanly even
  // when the launcher can't be reached, and the launcher still bounds one that
  // won't listen.
  session = sessionOf(state, worker);
  if (session?.conn != null && worker.signalledAt === null) signal(state, worker, session, now);
  else stopThroughLauncher(state, worker, now);
}

function poll(state: State, worker: Worker, now: number): void {
  worker.lastPollAt = now;
  const resolved = resolveLauncher(
    state,
    worker.workspaceId,
    worker.pool,
    workerLauncher(state, worker),
  );
  if ("error" in resolved) return pollFailed(state, worker);
  worker.pollingSince = now;
  state.effects.push({
    type: "poll",
    worker: worker.externalId,
    launcher: resolved.ok,
    data: worker.data,
  });
}

// What it was launched with: the launcher of the version of its pool that it
// was launched from. One that isn't known to be from any has only the pool's,
// while it lasts.
const workerLauncher = (state: State, worker: Worker) => {
  if (worker.launcher) return worker.launcher;
  const pool = poolOf(state, worker);
  return pool ? launcherOf(pool) : null;
};

export function polled(state: State, externalId: string, result: PollResult): void {
  const worker = findWorker(state, externalId);
  if (!worker) return;
  worker.pollingSince = null;
  if (result.status === "running") {
    worker.pollFailures = 0;
    worker.firstPollFailureAt = null;
    const detail = result.detail ?? null;
    if (detail !== worker.detail) {
      worker.detail = detail;
      state.sql.run("UPDATE workers SET detail = ? WHERE id = ?", detail, worker.id);
      state.touchWorkers(worker.workspaceId, worker.pool);
    }
  } else if (result.status === "exited") {
    // The launcher may only now know that the launch itself failed, which
    // counts against the pool as it would have at launch. So does a worker
    // that failed before it was ever ready (a bad command, typically): it
    // would otherwise be launched again, and fail again, straight away.
    const session = sessionOf(state, worker);
    const unready = session !== undefined && !ready(session);
    if (result.error !== null && (result.error.startsWith("launch_") || unready)) {
      recordFailure(state, poolFor(state, worker), result.error);
    }
    // One given up on for never becoming ready was stopped for it, so its
    // exit is whatever the stop made it, and what it was last waiting on says
    // more.
    if (worker.lostError !== null && (result.error === null || worker.stopRequested)) {
      deactivate(state, worker, worker.lostError, result.logs ?? worker.detail);
    } else {
      deactivate(state, worker, result.error, result.logs);
    }
  } else {
    pollFailed(state, worker);
  }
}

// Both bounds matter: a disconnected worker is polled every few seconds, so a
// count alone would run out inside an ordinary restart of the launcher's API.
function pollFailed(state: State, worker: Worker): void {
  const now = state.now();
  worker.pollFailures++;
  worker.firstPollFailureAt ??= now;
  if (
    worker.pollFailures >= POLL_FAILURE_THRESHOLD &&
    now - worker.firstPollFailureAt > POLL_FAILURE_GRACE_MS
  ) {
    deactivate(state, worker, "poll_error", null);
  }
}

export function workerExited(state: State, externalId: string): void {
  const worker = findWorker(state, externalId);
  if (worker) worker.lastPollAt = null;
}

// There's no answer to wait for: the worker drains and exits, and a poll is
// what says it has gone. So this is recorded as the worker having been asked,
// not as stopped, and the launcher is asked too if it's still there after the
// grace.
function signal(state: State, worker: Worker, session: Session, now: number): void {
  state.command(session.conn!, "stop", []);
  worker.signalledAt = now;
  worker.stopRetryAt = now + STOP_GRACE_MS;
  state.sql.run(
    `UPDATE workers SET stopping_at = COALESCE(stopping_at, ?), signalled_at = ?,
       stop_error = NULL WHERE id = ?`,
    now,
    now,
    worker.id,
  );
  state.touchWorkers(worker.workspaceId, worker.pool);
}

function stopThroughLauncher(state: State, worker: Worker, now: number): void {
  state.sql.run(
    "UPDATE workers SET stopping_at = COALESCE(stopping_at, ?) WHERE id = ?",
    now,
    worker.id,
  );
  state.touchWorkers(worker.workspaceId, worker.pool);
  const resolved = resolveLauncher(
    state,
    worker.workspaceId,
    worker.pool,
    workerLauncher(state, worker),
  );
  if ("error" in resolved) return stopFailed(state, worker, resolved.reason);
  worker.stopping = true;
  worker.stopRetryAt = null;
  state.effects.push({
    type: "stop",
    worker: worker.externalId,
    launcher: resolved.ok,
    data: worker.data,
  });
}

// A launcher that accepts a stop has only accepted it: the worker is stopped
// when a poll finds it gone.
export function stopped(state: State, externalId: string, result: StopResult): void {
  const worker = findWorker(state, externalId);
  if (!worker) return;
  worker.stopping = false;
  if (!result.ok) return stopFailed(state, worker, result.error);
  worker.stopRequested = true;
  state.sql.run(
    `UPDATE workers SET stop_requested_at = COALESCE(stop_requested_at, ?), stop_error = NULL
     WHERE id = ?`,
    state.now(),
    worker.id,
  );
  state.touchWorkers(worker.workspaceId, worker.pool);
}

// The worker may well still be running, so this is recorded as a failure, and
// asked again after a while.
function stopFailed(state: State, worker: Worker, error: string): void {
  worker.stopRetryAt = state.now() + STOP_RETRY_MS;
  state.sql.run("UPDATE workers SET stop_error = ? WHERE id = ?", error, worker.id);
  state.touchWorkers(worker.workspaceId, worker.pool);
}

// How many waiting executions each pool would take, and so how many workers
// to launch for each, now or once it's allowed to.
function planLaunches(state: State, now: number): void {
  state.nextLaunchAt = null;
  const demand = new Map<Pool, number>();
  const counts = poolCounts(state);
  for (const queue of state.queues.values()) {
    const head = queue[0];
    if (!head || !state.gives(head.workspaceId)) continue;
    const requires = head.options.effectiveRequires ?? {};
    const key = targetKey(head.workspaceId, head.module, head.target);
    const candidates = [...(state.pools.get(head.workspaceId)?.values() ?? [])]
      .filter(
        (pool) =>
          !pool.disabled &&
          launcherOf(pool) !== null &&
          hostsModule(pool, head.module) &&
          poolMatches(pool, requires),
      )
      // Not one whose workers come up without the target, until it's due
      // another try.
      .filter((pool) => {
        const until = undeclaredUntil(pool, key);
        if (until <= now) return true;
        state.nextLaunchAt = Math.min(state.nextLaunchAt ?? Infinity, until);
        return false;
      });
    if (candidates.length === 0) continue;
    // Spread between the pools that would take each, as far as matters: past
    // what a pool could launch for, more demand changes nothing, and stopping
    // there keeps a long queue from being walked on every pass.
    const wanted = new Map(candidates.map((pool) => [pool, demandBound(pool, counts)]));
    let turn = 0;
    for (const queued of queue) {
      const fits = candidates.filter(
        (pool) =>
          (demand.get(pool) ?? 0) < wanted.get(pool)! &&
          withinMaxDuration(pool, queued.options.timeoutMs),
      );
      if (fits.length > 0) {
        const pool = fits[turn++ % fits.length]!;
        demand.set(pool, (demand.get(pool) ?? 0) + 1);
      } else if (candidates.every((pool) => (demand.get(pool) ?? 0) >= wanted.get(pool)!)) {
        break;
      }
    }
  }
  for (const [pool, waiting] of demand) {
    const count = launchCount(pool, counts.get(pool) ?? EMPTY, waiting);
    if (count === 0) continue;
    const dueAt = launchDueAt(pool, counts.get(pool) ?? EMPTY);
    if (dueAt > now) {
      state.nextLaunchAt = Math.min(state.nextLaunchAt ?? Infinity, dueAt);
      continue;
    }
    for (let i = 0; i < count; i++) launch(state, pool);
  }
}

interface Counts {
  // What a pool's `maxWorkers` is a limit on: those in service, and those on
  // their way out with nothing left to finish.
  active: number;
  // On their way to taking work: not landed, or not yet ready.
  pending: number;
  latestAt: number | null;
}

const EMPTY: Counts = { active: 0, pending: 0, latestAt: null };

function poolCounts(state: State): Map<Pool, Counts> {
  const counts = new Map<Pool, Counts>();
  for (const worker of state.fleet.values()) {
    const pool = poolOf(state, worker);
    if (!pool) continue;
    const session = sessionOf(state, worker);
    // One that's been taken out of service is on its way to taking nothing,
    // and is no reason to hold back the launch of one in its place.
    const serving = worker.state === "active";
    // Nor does it count towards its pool's limit while it has work to finish:
    // that can be waiting on work that only another worker will take, and
    // would never finish if this one kept that worker from being launched.
    // With nothing left, it's about to be gone, and counts until it is.
    if (!serving && session && session.running.size > 0) continue;
    const pending = session && serving && (worker.data === null || !ready(session)) ? 1 : 0;
    const latestAt = serving ? worker.createdAt : null;
    const c = counts.get(pool);
    if (!c) {
      counts.set(pool, { active: 1, pending, latestAt });
    } else {
      c.active++;
      c.pending += pending;
      if (latestAt !== null) c.latestAt = Math.max(c.latestAt ?? 0, latestAt);
    }
  }
  return counts;
}

function workerCapacity(pool: Pool): number {
  const launcher = launcherOf(pool);
  const concurrency = (launcher && (launcherSetting(launcher, "concurrency") as number)) || 1;
  const max = poolSetting(pool, "maxExecutions");
  return typeof max === "number" ? Math.min(concurrency, max) : concurrency;
}

// The most waiting executions that could make a difference to a pool.
function demandBound(pool: Pool, counts: Map<Pool, Counts>): number {
  if (poolSetting(pool, "launchPolicy") !== "demand") return 1;
  const c = counts.get(pool) ?? EMPTY;
  const max = poolSetting(pool, "maxWorkers");
  const room = typeof max === "number" ? Math.max(0, max - c.active) : Infinity;
  return (room + c.pending) * workerCapacity(pool);
}

// A gradual pool launches one at a time, and none while a worker is still
// starting, as that one may be all that's needed, or may be broken. A demand
// pool launches enough for everything waiting, less what its starting workers
// will take. Either way, never past its `maxWorkers`.
function launchCount(pool: Pool, counts: Counts, waiting: number): number {
  const max = poolSetting(pool, "maxWorkers");
  const room = typeof max === "number" ? Math.max(0, max - counts.active) : waiting;
  let wanted: number;
  if (poolSetting(pool, "launchPolicy") === "demand") {
    const perWorker = workerCapacity(pool);
    const uncovered = waiting - counts.pending * perWorker;
    wanted = uncovered > 0 ? Math.ceil(uncovered / perWorker) : 0;
  } else {
    wanted = counts.pending > 0 ? 0 : 1;
  }
  return Math.min(wanted, room);
}

// A gradual pool launches no sooner than the interval after its last worker,
// and any pool waits out a backoff or a throttle's hold.
function launchDueAt(pool: Pool, counts: Counts): number {
  const latest = Math.max(counts.latestAt ?? -Infinity, pool.launchedAt ?? -Infinity);
  const interval =
    poolSetting(pool, "launchPolicy") === "demand" || latest === -Infinity
      ? 0
      : latest + LAUNCH_INTERVAL_MS;
  const { failures = 0, failedAt = 0, holdUntil = 0 } = pool.launches;
  const backoff = failures > 0 ? failedAt + backoffMs(failures) : 0;
  return Math.max(interval, backoff, holdUntil);
}

// What an execution is waiting on where no worker can take it, as far as the
// workspace's pools go, as the queue says it: a reason, and the pools it's
// about. The pools that would take it are those that host its module, provide
// what it requires, and take work as long as it may be; `busy` says there are
// workers that would take it, with no room.
//
// - `starting`: a worker is on its way, or is about to be launched (at
//   `retryAt`, if a pool is holding off).
// - `failing`: launches are failing, the latest with `error`, and are next
//   tried at `retryAt`.
// - `undeclared`: the pools' workers come up without the target, and one is
//   next tried at `retryAt`.
// - `full`: the pools have as many workers as they may.
// - `busy`: there are only workers started some other way, and they're full.
// - `disabled`: the pools that would take it are disabled.
// - `too_long`: its timeout is past what the pools take.
// - `requires`: pools host its module, but none provides what it requires.
// - `none`: nothing hosts its module at all.
export function poolsGate(
  state: State,
  queued: Pick<Queued, "workspaceId" | "module" | "target" | "options">,
  busy: boolean,
  now: number,
): Json {
  const gate = (reason: string, pools: Pool[], more: Obj = {}): Json => ({
    type: "workers",
    reason,
    pools: pools.map((pool) => pool.name).sort(),
    ...more,
  });
  const hosting = [...(state.pools.get(queued.workspaceId)?.values() ?? [])].filter(
    (pool) => launcherOf(pool) !== null && hostsModule(pool, queued.module),
  );
  const matching = hosting.filter((pool) =>
    poolMatches(pool, queued.options.effectiveRequires ?? {}),
  );
  const taking = matching.filter((pool) => withinMaxDuration(pool, queued.options.timeoutMs));
  const willing = taking.filter((pool) => !pool.disabled);
  if (willing.length === 0) {
    if (busy) return gate("busy", []);
    if (taking.length > 0) return gate("disabled", taking);
    if (matching.length > 0) return gate("too_long", matching);
    return hosting.length > 0 ? gate("requires", hosting) : gate("none", []);
  }
  // Those whose workers have the target, as far as is known. With none, it's
  // waiting on one that's holding off to try again.
  const key = targetKey(queued.workspaceId, queued.module, queued.target);
  const enabled = willing.filter((pool) => undeclaredUntil(pool, key) <= now);
  if (enabled.length === 0) {
    const retryAt = Math.min(...willing.map((pool) => undeclaredUntil(pool, key)));
    return gate("undeclared", willing, { retryAt });
  }
  const counts = poolCounts(state);
  const count = (pool: Pool) => counts.get(pool) ?? EMPTY;
  const starting = enabled.filter((pool) => count(pool).pending > 0);
  if (starting.length > 0) return gate("starting", starting);
  // Failing only if every pool that could launch for it is: one that isn't
  // will.
  const working = enabled.filter((pool) => failingValue(pool) === null);
  if (working.length === 0) {
    const [next] = enabled
      .map((pool) => ({ pool, failing: failingValue(pool)! }))
      .sort((a, b) => (a.failing["retryAt"] as number) - (b.failing["retryAt"] as number));
    const { error, retryAt } = next!.failing;
    return gate("failing", enabled, { error: error ?? null, retryAt: retryAt ?? null });
  }
  const open = working.filter((pool) => {
    const max = poolSetting(pool, "maxWorkers");
    return typeof max !== "number" || count(pool).active < max;
  });
  if (open.length === 0) return gate("full", working);
  const dueAt = Math.min(...open.map((pool) => launchDueAt(pool, count(pool))));
  return gate("starting", open, dueAt > now ? { retryAt: dueAt } : {});
}

// The earliest any worker needs looking at, for the timer.
export function fleetDeadline(state: State): number {
  let at = state.nextLaunchAt ?? Infinity;
  for (const worker of state.fleet.values()) {
    const session = sessionOf(state, worker);
    if (session?.readyDeadline != null) at = Math.min(at, session.readyDeadline + 1);
    if (worker.data === null) {
      if (session) at = Math.min(at, worker.createdAt + DEFAULT_ACTIVATION_TIMEOUT_MS);
      continue;
    }
    at = Math.min(at, nextPollAt(worker, session), drainAt(state, worker, session));
    at = Math.min(at, stopAt(worker, session));
  }
  return at === Infinity ? at : Math.max(at, state.now());
}

// Asked for through the API: a worker drained as though it had gone idle, or
// undrained, put back into service. One that's already been asked to leave
// can't be: nothing takes that back. Nor can one that's been retired, which
// was launched as its pool no longer is. Not found for one there isn't, or
// that isn't the pool's named.
export function changeWorker(
  state: State,
  workspaceId: number,
  externalId: string,
  value: WorkerState,
  pool?: string,
): "ok" | "not_found" | "stopping" | "retired" {
  const worker = findWorker(state, externalId);
  if (!worker || worker.workspaceId !== workspaceId) return "not_found";
  if (pool !== undefined && worker.pool !== pool) return "not_found";
  const stopping = worker.signalledAt !== null || worker.stopRequested || worker.stopping;
  if (value === "active" && stopping) return "stopping";
  if (value === "active" && worker.retired) return "retired";
  setWorkerState(state, worker, value, "requested");
  return "ok";
}

// Takes a pool's workers out of service, for others to be launched in their
// place as there's work: because what a worker is started with has changed
// (`replaced`), or because it was asked for (`restarted`), as it is when what's
// changed is somewhere the pool can't see, like the image a tag names. Or for
// none, as the pool's been deleted (`removed`), so that a busy one isn't taken
// up by a pool made again under the name. Each is drained: given nothing more,
// and stopped once it's done what it has, or at once if it has nothing. How
// many there were.
export function retireWorkers(
  state: State,
  workspaceId: number,
  name: string,
  reason: "replaced" | "restarted" | "removed",
): number {
  let retired = 0;
  for (const worker of state.fleet.values()) {
    if (worker.workspaceId !== workspaceId || worker.pool !== name) continue;
    if (worker.retired) continue;
    setWorkerState(state, worker, "draining", reason);
    retired++;
  }
  // The next is in place of these, not one more so soon after them. Nor is how
  // long these lived for any guide to how long it will: what's changed may be
  // just that (a function's timeout), or the pool may not be Lambda any more.
  const pool = state.pools.get(workspaceId)?.get(name);
  if (pool) {
    pool.launchedAt = null;
    if (pool.launches.lifetimeMs !== undefined) {
      const { lifetimeMs: _, ...launches } = pool.launches;
      saveLaunches(state, pool, launches);
    }
  }
  return retired;
}

// What sessions say about the workers they belong to.
export function sessionWorker(state: State, session: Session): { pool: string; state: string } | null {
  const worker = workerOf(state, session);
  return worker ? { pool: worker.pool, state: worker.state } : null;
}

// Where executions ran, by the session each was given to: the session, who
// asked for it, and for a pool's worker, the worker and its pool. From the
// database, in one query, as it's asked of sessions long gone as well as live
// ones, and of as many as a run's steps were spread over. A session there's no
// row for any more is left out.
export function sessionOrigins(state: State, sessionIds: number[]): Map<number, Obj> {
  const origins = new Map<number, Obj>();
  if (sessionIds.length === 0) return origins;
  const rows = state.sql.all<{
    id: number;
    external_id: string;
    created_by: string | null;
    worker: string | null;
    pool: string | null;
  }>(
    `SELECT s.id, s.external_id, s.created_by, w.external_id AS worker, w.pool
     FROM sessions s LEFT JOIN workers w ON w.session_id = s.id
     WHERE s.id IN (SELECT value FROM json_each(?))`,
    JSON.stringify([...new Set(sessionIds)]),
  );
  for (const row of rows) {
    origins.set(row.id, {
      id: row.external_id,
      createdBy: parsePrincipal(row.created_by),
      poolName: row.pool,
      workerId: row.worker,
    });
  }
  return origins;
}

interface TopicRow {
  id: number;
  external_id: string;
  state: number;
  created_at: number;
  started_at: number | null;
  start_error: string | null;
  stopping_at: number | null;
  stop_error: string | null;
  deactivated_at: number | null;
  error: string | null;
  logs: string | null;
  detail: string | null;
  pool_version: number | null;
  session: string | null;
  executions: number | null;
}

// A pool's latest workers, as its topic shows them. A worker is stopped once
// it's gone, cleanly, having been asked to: a stop asked for isn't a stop.
export function workersValue(state: State, workspaceId: number, pool: string): Obj {
  const value: Obj = {};
  for (const row of state.sql.all<TopicRow>(
    `SELECT w.id, w.external_id, ${WORKER_STATE} AS state, w.created_at, w.started_at,
       w.start_error, w.stopping_at, w.stop_error, w.deactivated_at, w.error, w.logs, w.detail,
       w.pool_version, s.external_id AS session, s.executions
     FROM workers w LEFT JOIN sessions s ON s.id = w.session_id
     WHERE w.workspace_id = ? AND w.pool = ?
     ORDER BY w.id DESC LIMIT ?`,
    workspaceId,
    pool,
    TOPIC_WORKERS,
  )) {
    const live = state.fleet.get(row.id);
    const session = live ? sessionOf(state, live) : undefined;
    value[row.external_id] = {
      startingAt: row.created_at,
      startedAt: row.started_at,
      startError: row.start_error,
      stoppingAt: row.stopping_at,
      stoppedAt:
        row.stopping_at !== null && row.deactivated_at !== null && row.error === null
          ? row.deactivated_at
          : null,
      stopError: row.stop_error,
      deactivatedAt: row.deactivated_at,
      error: row.error,
      logs: row.logs,
      state: live?.state ?? STATES[row.state] ?? "active",
      sessionId: row.session,
      connected: session?.conn != null,
      executions: session?.executions ?? row.executions ?? 0,
      detail: row.detail,
      // The version of the pool it was launched from, where that's known.
      poolVersion: row.pool_version,
    };
  }
  return value;
}
