// What one engine holds in memory, and how it's rebuilt. Everything here is either
// derivable from the database and the host's sockets, or a socket itself: `load`
// runs after every hibernation, so nothing may depend on having been here before.

import type { Principal, StudioKeys } from "./auth.ts";
import { Bundles } from "./cold.ts";
import type { CheckResult, ConnId, Effect, Host } from "./host.ts";
import { withdraw } from "./limits.ts";
import type { Producer, Subscription } from "./streams.ts";
import type { Json, Topics } from "./topics.ts";

export interface EngineConfig {
  version: string;
  apiVersion: string;
  requireAuth: boolean;
  superTokenHash: string | null;
  // The project's id, which service tokens and secrets are bound to.
  project?: string;
  // Signs service tokens and encrypts secrets. Neither works without it.
  secret?: string | null;
  // Studio's JWTs are accepted for these teams, signed by keys from this URL.
  studioUrl?: string;
  studioTeams?: string[] | null;
  // And those that are for the host alone, whatever the team. For an engine
  // whose host Studio only gives such a token for to those who should have
  // one, as it does for a project it had made, and can't for any other.
  studioHost?: boolean;
  // The launcher types pools may be configured with.
  launcherTypes?: string[];
  // Whether a pool may say where its launcher's API is (`endpoint`), in place
  // of where it's known to be. It may unless this is false, which is for a
  // host that anyone can make a pool on, and shouldn't be sent just anywhere.
  launcherEndpoints?: boolean;
  // Where the host issues tokens from, as an OpenID Connect issuer, if it
  // does: the URL its discovery document is under. A pool can then have a role
  // assumed with a token in place of credentials, by whoever trusts the issuer.
  identityIssuer?: string;
  // What launched workers connect to, as `host[:port]`, unless their pool says.
  engineHost?: string;
  // The database size, in bytes, past which settled runs go to cold storage.
  archiveThreshold?: number;
  // Whether the project starts on hold, and the most of each thing it may have.
  hold?: Hold | null;
  limits?: Limits;
}

// A project on hold gives no work out, and takes no new runs from outside.
// What's running finishes, what it submits waits, and everything can still be
// read. Why is the host's business: the reason is only passed on, to whoever
// asks why nothing's running. It isn't stored, so a host that wants it kept
// says so again whenever it builds the engine.
export interface Hold {
  reason: string;
}

// The most of each thing a project may have, where the host sets a limit (see
// `caps.ts`).
export interface Limits {
  // Steps in a run.
  runSteps?: number;
  // Workers connected at once.
  workers?: number;
  // Executions waiting to be given to a worker.
  queued?: number;
}

// Messages from a connection held until the bundles of the archived runs they
// name are fetched: what the first is waiting for, and fetches that failed,
// for which they go ahead as though the run weren't there. Everything after
// the first waits behind it, so that a connection's messages stay in order.
export interface Held {
  messages: string[];
  needs: Set<string>;
  failed: Set<string>;
}

// A tag's values, or `true` for any value (see tags.ts).
export type Tags = { [key: string]: string[] | true };

export const WORKSPACE_ACTIVE = 0;
export const WORKSPACE_PAUSED = 1;
export const WORKSPACE_ARCHIVED = 2;

// Archived workspaces aren't held: nothing runs in them, or can be based on them.
export interface Workspace {
  id: number;
  externalId: string;
  name: string;
  baseId: number | null;
  state: number;
}

export interface Session {
  id: number;
  externalId: string;
  secretHash: string;
  workspaceId: number;
  provides: Tags;
  accepts: Tags;
  targets: Set<string>;
  concurrency: number;
  draining: boolean;
  conn: ConnId | null;
  // execution external id -> whether the worker has reported it
  running: Map<string, boolean>;
  // How many executions it's been given, ever, and which of those each that's
  // running was. The count is written along with `seen_at`, not per execution, so
  // losing memory can lose the last few: it's only for display.
  executions: number;
  ordinals: Map<string, number>;
  // When `seen_at` was last written. See `checkLiveness`.
  seenWrittenAt: number;
  // When this session gives up, if nothing is connected to it.
  expiresAt: number | null;
  reconnectionTimeoutMs: number;
  // When a message last arrived, and when to next check on that. See `checkLiveness`.
  lastSeenAt: number;
  checkAt: number | null;
  // For a pool's worker: which, whether it has ever connected and said what
  // it can run, by when it has to have said, and since when it's been idle.
  // See `fleet.ts`.
  workerId: number | null;
  // Who asked for it, or null for one the engine opened for a pool's worker.
  createdBy: Principal | null;
  activated: boolean;
  declared: boolean;
  readyDeadline: number | null;
  idleAt: number;
}

export type WorkerState = "active" | "draining";

// A worker launched for a pool, until it's deactivated. What's in SQL is
// marked; the rest decides when to poll and stop, and is safe to lose.
export interface Worker {
  id: number;
  externalId: string;
  workspaceId: number;
  pool: string;
  createdAt: number;
  // SQL. The session is null once it has expired.
  sessionId: number | null;
  state: WorkerState;
  // Taken out of service for what its pool now is (replaced, restarted, or
  // the pool removed), so that how it fares says nothing of the pool. SQL, as
  // the reason for its latest state.
  retired: boolean;
  // SQL. Null until the launch has landed.
  data: unknown;
  // The pool's launcher config when it was launched, which is that of the
  // version of the pool it was launched from (SQL).
  launcher: { [key: string]: Json } | null;
  expiresAt: number | null;
  // SQL: when it was asked to stop over its connection, and whether its
  // launcher has accepted a stop.
  signalledAt: number | null;
  stopRequested: boolean;
  // When a stop is next due: the grace after a signal, or a retry.
  stopRetryAt: number | null;
  // Asked of the launcher and not yet answered.
  stopping: boolean;
  lastPollAt: number | null;
  pollingSince: number | null;
  pollFailures: number;
  firstPollFailureAt: number | null;
  // SQL: what its launcher last said it's waiting on, from a poll.
  detail: string | null;
  // Why it's being given up on, when its session expired before it was ever
  // ready, for a launcher that then reports it as having exited cleanly.
  lostError: string | null;
}

// How a pool's launches have gone, as in `pools.launches`.
export interface Launches {
  failures?: number;
  failedAt?: number;
  // What the latest of those failures was.
  error?: string;
  throttles?: number;
  holdUntil?: number;
  lifetimeMs?: number;
}

export interface Pool {
  workspaceId: number;
  name: string;
  // Which of its versions this is: the latest.
  version: number;
  definition: { [key: string]: Json };
  disabled: boolean;
  launches: Launches;
  // When it last launched a worker that started, which may since have gone, so
  // that one that exits at once isn't replaced at once. Only in memory: after
  // losing it, the latest of its active workers stands in.
  launchedAt: number | null;
  // The targets (by `targetKey`) that workers it launched came up without,
  // though it hosts their modules: how many times running, and when the
  // latest was, for holding off launching for them again. Only in memory:
  // losing it costs a launch.
  undeclared: Map<string, { count: number; at: number }>;
}

export interface Queued {
  runId: number;
  runExternalId: string;
  step: number;
  attempt: number;
  workspaceId: number;
  module: string;
  target: string;
  type: string;
  // Whether a step spawned this: a workflow that's a child gets a run of its own.
  child: boolean;
  arguments: string;
  options: StepOptions;
  executeAfter: number | null;
  createdAt: number;
}

export interface Retries {
  // Null for no limit.
  limit: number | null;
  backoffMinMs: number;
  backoffMaxMs: number;
}

export interface CacheConfig {
  params: boolean | number[];
  maxAgeMs: number | null;
  namespace: string | null;
  version: string | null;
}

// A limit on how many executions sharing a key run at once.
export interface Gate {
  key: string;
  limit: number;
}

export interface StreamsConfig {
  buffer: number | null;
  timeoutMs: number | null;
}

export interface StepOptions {
  retries?: Retries | null;
  timeoutMs?: number;
  streams?: StreamsConfig;
  delayMs?: number;
  recurrent?: boolean;
  waitFor?: number[];
  cache?: CacheConfig;
  cacheKey?: string;
  deferKey?: string;
  // As the step declared it, which is what the topic shows.
  requires?: Tags;
  // With what it inherits from the run, which is what it's matched on.
  effectiveRequires?: Tags;
  // The target's limit, and the limit of the group it was submitted in.
  concurrency?: Gate;
  group?: Gate;
  // The group it was submitted in, by its parent.
  groupId?: number;
}

export interface RunOptions {
  requires?: Tags;
  memo?: boolean;
  parent?: { executionId: string; module: string; target: string };
  // The catalog snapshot its executions start from, as a version id.
  catalog?: number;
  // Who submitted it, if anyone did.
  createdBy?: Principal;
}

// An unfinished execution that something could reuse.
export interface Reusable {
  workspaceId: number;
  module: string;
  target: string;
  cacheKey: string | undefined;
  deferKey: string | undefined;
  executeAfter: number | null;
  createdAt: number;
}

// A call blocked on a result. In `parked_calls` as well as here, because the
// socket it came in on can outlast this memory.
export interface Waiter {
  sessionId: number;
  requestId: number;
  from: string;
  handles: string[];
  expiresAt: number | null;
  suspend: boolean;
  // Whether executions that haven't finished when one of them has an answer are
  // cancelled.
  cancelRemaining: boolean;
}

// The topic group every workspace's queue is in.
export const QUEUE_GROUP = "\0queue";

export const targetKey = (workspaceId: number, module: string, target: string) =>
  `${workspaceId}\0${module}\0${target}`;

// One queue per target and requirement, so that whether a worker can take the
// head of a queue says the same for all of it, and nothing has to be scanned.
const queueKey = (queued: Queued) =>
  `${targetKey(queued.workspaceId, queued.module, queued.target)}\0${JSON.stringify(
    queued.options.effectiveRequires ?? {},
  )}`;

export class State {
  effects: Effect[] = [];
  // What a `select` that cancels the rest was waiting on: any executions that
  // haven't finished are cancelled before the operation's done.
  losers: string[] = [];
  sessions = new Map<number, Session>();
  sessionIds = new Map<string, number>();
  workspaces = new Map<number, Workspace>();
  // Connection -> session, for worker connections.
  workers = new Map<ConnId, number>();
  // target key -> what's ready to run, oldest first
  queues = new Map<string, Queued[]>();
  delayed: Queued[] = [];
  // What the timer was last set to. Undefined once it's fired, as it's then unset.
  wakeAt: number | null | undefined = null;
  waiting = new Map<string, Set<Waiter>>();
  // Waiters that can expire, so that a timer needn't walk all of them.
  timed = new Set<Waiter>();
  // Execution -> the calls it has blocked.
  callers = new Map<string, Set<Waiter>>();
  // Execution -> what it could be reused for, while it's unfinished.
  reusable = new Map<string, Reusable>();
  // Workspace and cache key -> the unfinished executions that will produce it.
  inFlight = new Map<string, Set<string>>();
  // Workspace and defer key -> the unassigned execution the others defer to.
  deferrable = new Map<string, string>();
  // Concurrency limits, by workspace and key: the executions holding a permit,
  // and those let in to take one, with what each holds or was promised. See
  // `limits.ts`.
  permits = new Map<string, Set<string>>();
  holding = new Map<string, string[]>();
  promised = new Map<string, Set<string>>();
  promises = new Map<string, string[]>();
  // What's waiting for a permit, oldest first, and where each is.
  gated = new Map<string, Queued[]>();
  parked = new Map<string, string>();
  // Stream subscriptions by consumer and id, and by stream; producer credit by
  // stream, null for one without backpressure, filled in as it's needed; and
  // the parked calls waiting on each stream. See `streams.ts`.
  subscriptions = new Map<string, Map<number, Subscription>>();
  subscribers = new Map<string, Set<Subscription>>();
  producers = new Map<string, Producer | null>();
  streamWaiting = new Map<string, Set<string>>();
  // Catalog path -> what parked calls are waiting for at it. See `catalog.ts`.
  catalogWaiting = new Map<string, Set<string>>();
  topics!: Topics;
  // Who the operation in progress is being done for, if anyone.
  actor: Principal | null = null;
  // Goes up whenever something that usage counts happens (see usage.ts), to
  // tell that there's more to count. Safe to lose.
  used = 0;
  // Studio's keys, read from SQL when they're first needed. Undefined until
  // then. When a fetch was last tried, and the tokens already verified, are
  // only to save work, and safe to lose.
  studioKeys: StudioKeys | null | undefined = undefined;
  studioKeysTriedAt: number | null = null;
  verifiedTokens = new Set<string>();
  // Cold storage, all safe to lose: fetched bundles; runs whose bundle is being
  // put, and the runs being fetched, with when; messages held for a fetch; when
  // the size was last looked at; and when an archiving pass is due, which is
  // undefined when memory has been lost, so that the next wake looks. See
  // `cold.ts`.
  bundles = new Bundles();
  putting = new Set<string>();
  fetching = new Map<string, number>();
  held = new Map<ConnId, Held>();
  sizeReadAt = 0;
  sizeCheckAt: number | null | undefined = undefined;
  // When the next batch of a forced pass is due, if one's under way. Rebuilt
  // from SQL.
  forcedAt: number | null = null;
  // Runs archived since the walk through them last started again.
  cycleArchived = 0;
  // Pools, by workspace and name, and the workers launched for them that are
  // still active, by id and by external id. Rebuilt from SQL. When a pool
  // that wants a worker can next launch one, as the last pass found. See
  // `fleet.ts`.
  pools = new Map<number, Map<string, Pool>>();
  fleet = new Map<number, Worker>();
  workerIds = new Map<string, number>();
  nextLaunchAt: number | null = null;
  // Pool checks the host has made, by key, until the request that asked for
  // each has its result. Losing them only means checking again.
  checks = new Map<string, { result: CheckResult; at: number }>();

  // Why the project is on hold, if it is. Not rebuilt: it's the host's to say.
  hold: Hold | null;

  constructor(
    readonly host: Host,
    readonly config: EngineConfig,
  ) {
    this.hold = config.hold ?? null;
  }

  get sql() {
    return this.host.sql;
  }

  now(): number {
    return this.host.now();
  }

  send(conn: ConnId, frame: Json): void {
    this.effects.push({ type: "send", conn, frame: JSON.stringify(frame) });
  }

  command(conn: ConnId, command: string, params: Json[]): void {
    this.send(conn, [1, { command, params }]);
  }

  close(conn: ConnId, reason: string): void {
    this.effects.push({ type: "close", conn, code: 4000, reason });
  }

  addSession(session: Session): void {
    this.sessions.set(session.id, session);
    this.sessionIds.set(session.externalId, session.id);
    this.touchSessions(session.workspaceId);
  }

  removeSession(session: Session): void {
    this.sessions.delete(session.id);
    this.sessionIds.delete(session.externalId);
    this.touchSessions(session.workspaceId);
  }

  // The sessions topic is rebuilt whole: there are few sessions, and what it
  // shows changes with nearly everything they do.
  touchSessions(workspaceId: number): void {
    const workspace = this.workspaces.get(workspaceId);
    if (workspace) this.topics.touch(`workspaces/${workspace.externalId}/sessions`);
  }

  // A pool's topic shows whether its workers' sessions are connected, and how
  // many executions they've had.
  touchSession(session: Session): void {
    this.touchSessions(session.workspaceId);
    const worker = session.workerId === null ? undefined : this.fleet.get(session.workerId);
    if (worker) this.touchWorkers(worker.workspaceId, worker.pool);
  }

  // A pool's workers have changed. So may what's waiting for one have to wait
  // on, which the queues say.
  touchWorkers(workspaceId: number, pool: string): void {
    const workspace = this.workspaces.get(workspaceId);
    if (workspace) this.topics.touch(`workspaces/${workspace.externalId}/pools/${pool}`);
    this.topics.touchGroup(QUEUE_GROUP, "");
  }

  // The pool itself has: what it is, or how its launches are going.
  touchPool(workspaceId: number, pool: string): void {
    const workspace = this.workspaces.get(workspaceId);
    if (workspace) this.topics.touch(`workspaces/${workspace.externalId}/pools`, pool);
    this.touchWorkers(workspaceId, pool);
  }

  // Whether a workspace's work is being given out: not while it's paused, nor
  // while the project is on hold.
  gives(workspaceId: number): boolean {
    return this.hold === null && this.workspaces.get(workspaceId)?.state === WORKSPACE_ACTIVE;
  }

  enqueue(queued: Queued): void {
    if (queued.executeAfter !== null && queued.executeAfter > this.now()) {
      this.delayed.push(queued);
      return;
    }
    const key = queueKey(queued);
    const queue = this.queues.get(key);
    if (queue) queue.push(queued);
    else this.queues.set(key, [queued]);
  }

  // Puts an execution back in its queue in the order it was created, as it's
  // been waiting for longer than what's come since.
  requeue(queued: Queued): void {
    const key = queueKey(queued);
    const queue = this.queues.get(key);
    if (!queue) {
      this.queues.set(key, [queued]);
      return;
    }
    let index = 0;
    while (index < queue.length && !this.before(queued, queue[index]!)) index++;
    queue.splice(index, 0, queued);
  }

  before(a: Queued, b: Queued): boolean {
    if (a.createdAt !== b.createdAt) return a.createdAt < b.createdAt;
    if (a.runId !== b.runId) return a.runId < b.runId;
    if (a.step !== b.step) return a.step < b.step;
    return a.attempt < b.attempt;
  }

  // Takes an execution back out, because it's been cancelled before it started.
  dequeue(runId: number, run: string, step: number, attempt: number): void {
    const matches = (q: Queued) =>
      q.runId === runId && q.step === step && q.attempt === attempt;
    this.delayed = this.delayed.filter((q) => !matches(q));
    withdraw(this, `${run}:${step}:${attempt}`);
    for (const [key, queue] of this.queues) {
      const index = queue.findIndex(matches);
      if (index < 0) continue;
      queue.splice(index, 1);
      if (queue.length === 0) this.queues.delete(key);
      return;
    }
  }

  generateId(prefix: string, table: string, length: number): string {
    for (let size = length; ; size++) {
      for (let attempt = 0; attempt < 3; attempt++) {
        const id = prefix + this.randomId(size);
        const taken = this.sql.get(`SELECT 1 AS found FROM ${table} WHERE external_id = ?`, id);
        if (!taken) return id;
      }
    }
  }

  randomId(length: number): string {
    const ID_CHARS = "bcdfghjklmnpqrstvwxyzBCDFGHJKLMNPQRSTVWXYZ23456789";
    return Array.from(this.host.random(length), (b) => ID_CHARS[b % ID_CHARS.length]).join("");
  }

  // Every workspace's view of the run, since any of them can show this step, and
  // the queues, which are rebuilt whole: a step doesn't say which attempt changed.
  touchStep(runExternalId: string, step: number): void {
    this.topics.touchGroup(runExternalId, `${runExternalId}:${step}`);
    this.topics.touchGroup(QUEUE_GROUP, "");
  }

  // A workspace and the ones it inherits from, nearest first.
  chain(workspaceId: number): number[] {
    const ids: number[] = [];
    for (
      let workspace = this.workspaces.get(workspaceId);
      workspace && !ids.includes(workspace.id);
      workspace = workspace.baseId === null ? undefined : this.workspaces.get(workspace.baseId)
    ) {
      ids.push(workspace.id);
    }
    return ids;
  }
}
