import { type HttpRequest, type HttpResponse, failure, json, operation, poolChecksNeeded } from "./api.ts";
import {
  type Access,
  type Principal,
  authenticate,
  coversAny,
  studioKeysFetched,
  studioKeysUrl,
  tokenSession,
} from "./auth.ts";
import { exceeded } from "./caps.ts";
import {
  checkSize,
  coldNeeds,
  fetchBundle,
  forcedPass,
  forcing,
  loaded,
  noticeSize,
  rehydrate,
  runInPath,
  stored,
} from "./cold.ts";
import { isObject } from "./fields.ts";
import { decodeBase64Url } from "./hash.ts";
import {
  activated,
  checked,
  fleetDeadline,
  hasCheck,
  launched,
  loadFleet,
  poolCheck,
  polled,
  runFleet,
  stopped,
  workerExited,
} from "./fleet.ts";
import type {
  Attachment,
  CheckRequest,
  CheckResult,
  ConnId,
  Host,
  LaunchResult,
  PollResult,
  StopResult,
} from "./host.ts";
import {
  abandon,
  admit,
  expireWaiter,
  index,
  queuedFrom,
  redeliver,
  release,
} from "./lifecycle.ts";
import { hold } from "./limits.ts";
import { track, trackDeferrable } from "./reuse.ts";
import { migrations } from "./schema.ts";
import { search } from "./search.ts";
import {
  LIVENESS_TIMEOUT_MS,
  REPORT_GRACE_MS,
  assign,
  sessionFor,
  writeSeen,
} from "./scheduler.ts";
import { migrate } from "./sql/migrate.ts";
import {
  type EngineConfig,
  type Hold,
  type Limits,
  QUEUE_GROUP,
  type Session,
  State,
  type Tags,
} from "./state.ts";
import { loadStreams } from "./streams.ts";
import { type Json, Topics } from "./topics.ts";
import { type Usage, usage } from "./usage.ts";
import { route } from "./views.ts";
import { type WorkerMessage, cancelLosers, namedRuns, workerMessage } from "./worker.ts";
import { liveWorkspace, loadWorkspaces, WORKSPACES, type WorkspaceRow } from "./workspaces.ts";

export type { EngineConfig, Hold, HttpRequest, HttpResponse, Limits };

// What the host has to fetch before making a request: a URL, given to
// `fetched`; an object from cold storage, given to `coldLoaded`; or a check of
// a pool's launcher, made with what a launch would be (less a session) and
// given to `checked`.
export type Need =
  | { type: "url"; url: string }
  | { type: "cold"; key: string }
  | ({ type: "check"; key: string } & CheckRequest);

export type Upgrade =
  | { ok: true; protocol: string | null; attachment: Attachment }
  | { ok: false; response: HttpResponse };

export class Engine {
  private readonly state: State;
  // A wake that fails holds the timer back, longer each time, so one that keeps
  // failing doesn't spin. Memory only: losing it just means retrying sooner.
  private waking = false;
  private wakeFailures = 0;
  private retryAt = 0;

  constructor(host: Host, config: EngineConfig) {
    migrate(host.sql, migrations);
    this.state = new State(host, config);
    const { state } = this;
    state.topics = new Topics(
      (path, scopes) => route(state, path, scopes),
      (effect) => state.effects.push(effect),
      () => state.now(),
      (token) => tokenRevoked(state, token),
    );
    this.load();
    this.reschedule();
    this.flushEffects();
  }

  // Rebuilds everything in memory from what survives: the database, and the
  // sockets the host is holding. It's what happens after hibernation, and it has
  // to scale with active work rather than history.
  private load(): void {
    const { state } = this;
    const { sql } = state;
    state.sessions.clear();
    state.sessionIds.clear();
    state.workers.clear();
    state.queues.clear();
    state.delayed = [];
    state.waiting.clear();
    state.timed.clear();
    state.callers.clear();
    state.reusable.clear();
    state.inFlight.clear();
    state.deferrable.clear();
    state.permits.clear();
    state.holding.clear();
    state.promised.clear();
    state.promises.clear();
    state.gated.clear();
    state.parked.clear();
    state.subscriptions.clear();
    state.subscribers.clear();
    state.producers.clear();
    state.streamWaiting.clear();
    state.catalogWaiting.clear();
    state.studioKeys = undefined;
    state.putting.clear();
    state.fetching.clear();
    state.held.clear();
    state.sizeCheckAt = undefined;
    state.sizeReadAt = 0;
    const now = state.now();
    state.forcedAt = forcing(state) ? now : null;
    loadWorkspaces(state);

    for (const row of sql.all<{
      id: number;
      external_id: string;
      secret_hash: string;
      workspace_id: number;
      provides: string;
      accepts: string;
      targets: string | null;
      concurrency: number;
      activation_timeout_ms: number;
      reconnection_timeout_ms: number;
      activated_at: number | null;
      disconnected_at: number | null;
      seen_at: number | null;
      executions: number;
      idle_at: number | null;
      draining_at: number | null;
      created_at: number;
      created_by: string | null;
    }>(
      `SELECT s.id, s.external_id, s.secret_hash, s.workspace_id, s.provides, s.accepts,
         t.targets, s.concurrency, s.activation_timeout_ms, s.reconnection_timeout_ms,
         s.activated_at, s.disconnected_at, s.seen_at, s.executions, s.idle_at, s.draining_at,
         s.created_at, s.created_by
       FROM sessions s LEFT JOIN target_sets t ON t.id = s.target_set_id
       WHERE s.expired_at IS NULL`,
    )) {
      state.addSession({
        id: row.id,
        externalId: row.external_id,
        secretHash: row.secret_hash,
        workspaceId: row.workspace_id,
        provides: JSON.parse(row.provides) as Tags,
        accepts: JSON.parse(row.accepts) as Tags,
        targets: new Set<string>(row.targets ? JSON.parse(row.targets) : []),
        concurrency: row.concurrency,
        draining: row.draining_at !== null,
        conn: null,
        running: new Map(),
        executions: row.executions,
        ordinals: new Map(),
        seenWrittenAt: row.seen_at ?? 0,
        expiresAt:
          row.activated_at === null
            ? row.created_at + row.activation_timeout_ms
            : (row.disconnected_at ?? now) + row.reconnection_timeout_ms,
        reconnectionTimeoutMs: row.reconnection_timeout_ms,
        lastSeenAt: row.seen_at ?? now,
        checkAt: null,
        workerId: null,
        createdBy: row.created_by ? (JSON.parse(row.created_by) as Principal) : null,
        activated: row.activated_at !== null,
        declared: row.targets !== null,
        // It last connected when its liveness was last written.
        readyDeadline:
          row.activated_at !== null && row.targets === null
            ? (row.seen_at ?? now) + row.activation_timeout_ms
            : null,
        idleAt: row.idle_at ?? row.activated_at ?? row.created_at,
      });
    }

    for (const { id, attachment } of state.host.connections()) {
      const a = attachment as
        | { kind: "worker"; session: number; held?: boolean }
        | { kind: "worker-pending" }
        | {
            kind: "topics";
            subscriptions: Record<string, string>;
            workspaces?: string[];
            expiresAt?: number | null;
            token?: string | null;
          };
      if (a.kind === "worker") {
        const session = state.sessions.get(a.session);
        if (!session) {
          state.close(id, "session_invalid");
          continue;
        }
        // Messages held for cold storage were lost with memory. Closing the
        // connection makes the worker send what it's still waiting on again.
        if (a.held) {
          state.close(id, "messages_lost");
          continue;
        }
        session.conn = id;
        session.expiresAt = null;
        state.workers.set(id, session.id);
      } else if (a.kind === "topics") {
        const { workspaces = ["*"], expiresAt, token } = a;
        state.topics.restore(id, a.subscriptions, { scopes: workspaces, expiresAt, token });
      }
    }

    for (const row of sql.all<{
      run_id: number;
      step: number;
      attempt: number;
      workspace_id: number;
      execute_after: number | null;
      session_id: number | null;
      assigned_at: number | null;
      ordinal: number | null;
      created_at: number;
      gated: number;
      external_id: string;
      module: string;
      target: string;
      type: string;
      parent_step: number | null;
      arguments: string;
      options: string;
    }>(
      `SELECT e.run_id, e.step, e.attempt, e.workspace_id, e.execute_after, e.session_id,
         e.assigned_at, e.ordinal, e.created_at, r.external_id, s.module, s.target, s.type,
         s.parent_step, s.arguments, s.options,
         EXISTS (
           SELECT 1 FROM execution_waits w
           WHERE w.run_id = e.run_id AND w.step = e.step AND w.attempt = e.attempt
         ) AS gated
       FROM executions e
       JOIN runs r ON r.id = e.run_id
       JOIN steps s ON s.run_id = e.run_id AND s.number = e.step
       WHERE e.completed_at IS NULL
       ORDER BY e.created_at`,
    )) {
      const id = `${row.external_id}:${row.step}:${row.attempt}`;
      const queued = queuedFrom(
        { runId: row.run_id, run: row.external_id, step: row.step },
        row.attempt,
        row.workspace_id,
        row,
        row.execute_after,
        row.created_at,
      );
      track(state, id, queued, row.created_at);
      if (row.session_id !== null) {
        const session = state.sessions.get(row.session_id);
        if (session) {
          // As though reported: the worker heartbeats while it has anything,
          // so the next heartbeat that leaves this out means it's gone. One
          // only just sent may not have reached the worker yet.
          session.running.set(id, (row.assigned_at ?? 0) <= now - REPORT_GRACE_MS);
          session.ordinals.set(id, row.ordinal ?? 0);
          session.executions = Math.max(session.executions, row.ordinal ?? 0);
        }
        hold(state, queued);
        continue;
      }
      trackDeferrable(state, id);
      if (row.gated) continue;
      // Its time may have come while nothing was awake to notice. If so the timer
      // goes straight away, and it's admitted then: nothing can be written here.
      if (row.execute_after !== null) state.delayed.push(queued);
      else state.enqueue(queued);
    }

    for (const session of state.sessions.values()) {
      if (session.running.size > 0 && session.conn !== null) {
        session.checkAt = session.lastSeenAt + LIVENESS_TIMEOUT_MS;
      }
    }

    for (const row of sql.all<{
      session_id: number;
      request_id: number;
      source: string;
      handles: string;
      expires_at: number | null;
      suspend: number;
      cancel_remaining: number;
    }>("SELECT * FROM parked_calls")) {
      // Without its connection the call has failed, and the worker will send it
      // again when it's back.
      if (state.sessions.get(row.session_id)?.conn == null) {
        sql.run(
          "DELETE FROM parked_calls WHERE session_id = ? AND request_id = ?",
          row.session_id,
          row.request_id,
        );
        continue;
      }
      index(state, {
        sessionId: row.session_id,
        requestId: row.request_id,
        from: row.source,
        handles: JSON.parse(row.handles) as string[],
        expiresAt: row.expires_at,
        suspend: row.suspend === 1,
        cancelRemaining: row.cancel_remaining === 1,
      });
    }

    loadStreams(state);
    loadFleet(state);
  }

  // Runs an event as one transaction. Effects go out only once it has committed.
  // If it fails, what's in memory may disagree with the rolled-back database, so
  // memory is rebuilt rather than trusted. One that might have grown the
  // database looks at its size, every so often: the timer and the host's
  // callbacks pass `grows` as false.
  private op<T>(fn: () => T, grows = true): T {
    const { state } = this;
    const before = state.effects.length;
    try {
      const result = state.sql.transaction(() => {
        const value = fn();
        assign(state);
        if (runFleet(state)) assign(state);
        // Cancelling can finish something that another call was waiting on.
        while (cancelLosers(state)) assign(state);
        return value;
      });
      if (grows) noticeSize(state);
      state.topics.flush();
      this.reschedule();
      this.flushEffects();
      return result;
    } catch (error) {
      state.effects.length = before;
      state.losers = [];
      this.load();
      if (this.waking) {
        this.wakeFailures++;
        const delay = WAKE_RETRY_MIN_MS * 2 ** (this.wakeFailures - 1);
        this.retryAt = state.now() + Math.min(delay, WAKE_RETRY_MAX_MS);
      }
      // What was rebuilt still needs its timer, which a wake has spent, and
      // whatever loading had to say, connections it closed say.
      this.reschedule();
      this.flushEffects();
      throw error;
    }
  }

  private flushEffects(): void {
    const { state } = this;
    if (state.effects.length === 0) return;
    const effects = state.effects;
    state.effects = [];
    state.host.dispatch(effects);
  }

  private reschedule(): void {
    const { state } = this;
    let at = Infinity;
    for (const session of state.sessions.values()) {
      if (session.expiresAt !== null) at = Math.min(at, session.expiresAt);
      if (session.checkAt !== null) at = Math.min(at, session.checkAt);
    }
    for (const { executeAfter } of state.delayed) at = Math.min(at, executeAfter!);
    for (const { expiresAt } of state.timed) at = Math.min(at, expiresAt!);
    if (typeof state.sizeCheckAt === "number") at = Math.min(at, state.sizeCheckAt);
    if (state.forcedAt !== null) at = Math.min(at, state.forcedAt);
    at = Math.min(at, fleetDeadline(state));
    const next = at === Infinity ? null : Math.max(at, this.retryAt);
    // Setting the timer can cost a write, so only say when it's changed. One
    // that's fired needs no clearing.
    if (next !== state.wakeAt && !(next === null && state.wakeAt === undefined)) {
      state.wakeAt = next;
      state.effects.push({ type: "wakeAt", at: next });
    }
  }

  wake(): void {
    // The timer that called this is spent, so it's set again even for the same
    // time: a timer can fire a little early, and find nothing due yet.
    this.state.wakeAt = undefined;
    this.waking = true;
    try {
      this.wakeOp();
      this.wakeFailures = 0;
      this.retryAt = 0;
    } finally {
      this.waking = false;
    }
  }

  private wakeOp(): void {
    this.op(() => {
      const { state } = this;
      const now = state.now();
      for (const session of [...state.sessions.values()]) {
        this.checkLiveness(session, now);
        if (session.expiresAt !== null && session.expiresAt <= now) {
          state.sql.run(
            "UPDATE sessions SET expired_at = ?, secret_hash = '' WHERE id = ?",
            now,
            session.id,
          );
          abandon(state, session);
          state.removeSession(session);
        }
      }
      const due = state.delayed.filter((q) => q.executeAfter! <= now);
      state.delayed = state.delayed.filter((q) => q.executeAfter! > now);
      for (const queued of due) admit(state, queued);
      for (const waiter of [...state.timed]) {
        if (waiter.expiresAt! <= now) expireWaiter(state, waiter);
      }
      // At most one batch of archiving per wake: a forced pass first, then one
      // for size, which is unknown after losing memory, so looked at then.
      const { sizeCheckAt } = state;
      if (state.forcedAt !== null && state.forcedAt <= now) {
        forcedPass(state);
      } else if (sizeCheckAt === undefined || (sizeCheckAt !== null && sizeCheckAt <= now)) {
        checkSize(state);
      }
    }, false);
  }

  // A socket can stay open after its client has gone, so a session with work
  // running has to keep proving itself. Its deadline moves with every message, but
  // the timer doesn't: it's only looked at when it's due, because setting the timer
  // per heartbeat would be a write for each.
  private checkLiveness(session: Session, now: number): void {
    const { state } = this;
    if (session.checkAt === null || session.checkAt > now) return;
    if (session.running.size === 0) {
      session.checkAt = null;
      return;
    }
    const deadline = session.lastSeenAt + LIVENESS_TIMEOUT_MS;
    if (deadline > now) {
      session.checkAt = deadline;
      writeSeen(state, session, session.lastSeenAt);
    } else if (session.conn !== null) {
      const { conn } = session;
      state.close(conn, "liveness_timeout");
      this.disconnect(conn);
    } else {
      session.checkAt = null;
    }
  }

  // Whether losing this engine's memory would lose nothing: what lets an idle
  // project be unloaded, and what the tests hold the engine to.
  quiescent(): boolean {
    const { state } = this;
    if (state.delayed.length > 0 || state.waiting.size > 0) return false;
    if (state.putting.size > 0 || state.fetching.size > 0 || state.held.size > 0) return false;
    // Workers have to be watched until they've gone.
    if (state.fleet.size > 0) return false;
    for (const session of state.sessions.values()) {
      if (session.running.size > 0) return false;
    }
    for (const queue of state.queues.values()) {
      for (const queued of queue) {
        if (sessionFor(state, queued)) return false;
      }
    }
    return true;
  }

  idle(): boolean {
    return this.quiescent() && this.state.host.connections().length === 0;
  }

  // Sockets

  upgrade(request: HttpRequest): Upgrade {
    const version = this.checkVersion(request.query["version"]);
    if (version) return { ok: false, response: version };

    const token = (prefix: string) =>
      socketToken(request.headers["sec-websocket-protocol"], prefix);

    if (request.path === "/worker") {
      // Checked before there's a socket, so that only a worker gets one. The
      // rest of what could refuse it is looked at once it's connected.
      const session = tokenSession(this.state, token("session."));
      if (!session) return { ok: false, response: failure(401, "session_invalid") };
      return {
        ok: true,
        protocol: "v1",
        attachment: {
          kind: "worker-pending",
          token: token("session."),
          workspace: request.query["workspaceId"] ?? null,
        },
      };
    }
    if (request.path === "/topics") {
      const bearer = token("bearer.");
      const access = authenticate(this.state, bearer, request.headers["host"]);
      if (!access || access.type === "session") {
        return { ok: false, response: failure(401, "unauthorized") };
      }
      return {
        ok: true,
        protocol: bearer ? "v1" : null,
        attachment: {
          kind: "topics",
          subscriptions: {},
          workspaces: access.workspaces,
          expiresAt: access.expiresAt ?? null,
          token: access.type === "service" ? access.principal!.externalId : null,
        },
      };
    }
    return { ok: false, response: failure(404, "not_found") };
  }

  opened(conn: ConnId, attachment: Attachment): void {
    const a = attachment as {
      kind: string;
      token: string | null;
      workspace: string | null;
      workspaces?: string[];
      expiresAt?: number | null;
    };
    if (a.kind === "topics") {
      const { workspaces = ["*"], expiresAt, token } = a;
      this.state.topics.grant(conn, { scopes: workspaces, expiresAt, token });
    }
    if (a.kind !== "worker-pending") return;
    this.op(() => this.resume(conn, a.token, a.workspace));
  }

  private resume(conn: ConnId, token: string | null, workspace: string | null): void {
    const { state } = this;
    const session = tokenSession(state, token);
    if (!session) {
      state.close(conn, "session_invalid");
      return;
    }
    const row = state.sql.get<{ external_id: string }>(
      "SELECT external_id FROM workspaces WHERE id = ?",
      session.workspaceId,
    );
    if (row?.external_id !== workspace) {
      state.close(conn, "workspace_mismatch");
      return;
    }

    // One with work running is let back in whatever the limit: it's not one
    // more worker, and its work would be lost. Nor is one taking over from a
    // connection it already has.
    const others = state.workers.size - (session.conn === null ? 0 : 1);
    if (session.running.size === 0 && exceeded(state, "workers", others)) {
      state.close(conn, "limit_exceeded");
      return;
    }
    if (session.conn !== null) {
      state.workers.delete(session.conn);
      state.close(session.conn, "replaced");
      this.releaseCalls(session);
    }
    const now = state.now();
    state.sql.run(
      `UPDATE sessions SET disconnected_at = NULL, seen_at = ?,
         activated_at = COALESCE(activated_at, ?) WHERE id = ?`,
      now,
      now,
      session.id,
    );
    session.conn = conn;
    session.expiresAt = null;
    session.lastSeenAt = now;
    session.seenWrittenAt = now;
    if (session.running.size > 0) session.checkAt = now + LIVENESS_TIMEOUT_MS;
    // Whatever it was sent was on an earlier connection, so it has it by now or
    // it was lost with that: if it's not in the next heartbeat, it's not running.
    for (const id of session.running.keys()) session.running.set(id, true);
    activated(state, session);
    state.workers.set(conn, session.id);
    state.touchSession(session);
    state.effects.push({
      type: "attach",
      conn,
      attachment: { kind: "worker", session: session.id },
    });
    state.send(conn, [0, session.externalId, [...session.running.keys()]]);
    redeliver(state, session);
  }

  message(conn: ConnId, text: string): void {
    const { state } = this;
    const sessionId = state.workers.get(conn);
    if (sessionId !== undefined) state.sessions.get(sessionId)!.lastSeenAt = state.now();
    const held = state.held.get(conn);
    if (held) held.messages.push(text);
    else this.receive(conn, text, new Set());
  }

  // Handles a message, unless it names an archived run whose bundle isn't
  // loaded, in which case it's held until it is. Most only read the bundle; a
  // worker's message that may change the run brings it back first. False if
  // it was held.
  private receive(conn: ConnId, text: string, failed: Set<string>): boolean {
    const { state } = this;
    const sessionId = state.workers.get(conn);
    const message = sessionId === undefined ? null : (JSON.parse(text) as WorkerMessage);
    const { reads, writes } = message
      ? namedRuns(message)
      : { reads: subscribedRun(text), writes: [] };
    const { archived, unloaded } = coldNeeds(
      state,
      [...reads, ...writes].filter((run) => !failed.has(run)),
    );
    if (unloaded.length > 0) {
      this.hold(conn, text, unloaded, failed);
      return false;
    }
    if (!message) {
      this.op(() => state.topics.message(conn, text));
      return true;
    }
    const session = state.sessions.get(sessionId!)!;
    this.op(() => {
      for (const run of writes) if (archived.includes(run)) rehydrate(state, run);
      workerMessage(state, session, message);
    });
    return true;
  }

  private hold(conn: ConnId, text: string, needs: string[], failed: Set<string>): void {
    const { state } = this;
    state.held.set(conn, { messages: [text], needs: new Set(needs), failed });
    this.op(() => {
      for (const run of needs) fetchBundle(state, run);
      const session = state.workers.get(conn);
      if (session !== undefined) {
        state.effects.push({
          type: "attach",
          conn,
          attachment: { kind: "worker", session, held: true },
        });
      }
    }, false);
  }

  // Replays a connection's held messages, in order, until one has to wait.
  private drain(conn: ConnId): void {
    const { state } = this;
    const held = state.held.get(conn);
    if (!held) return;
    state.held.delete(conn);
    for (const [index, text] of held.messages.entries()) {
      try {
        if (!this.receive(conn, text, held.failed)) {
          state.held.get(conn)!.messages.push(...held.messages.slice(index + 1));
          return;
        }
      } catch (error) {
        state.held.delete(conn);
        this.op(() => state.close(conn, "protocol_error"), false);
        throw error;
      }
    }
    const session = state.workers.get(conn);
    if (session !== undefined) {
      this.op(() => {
        state.effects.push({ type: "attach", conn, attachment: { kind: "worker", session } });
      }, false);
    }
  }

  // Launchers

  // A launch has landed, or failed. False if the worker is no longer wanted,
  // in which case the host stops what it launched.
  launched(worker: string, result: LaunchResult): boolean {
    return this.op(() => launched(this.state, worker, result), false);
  }

  polled(worker: string, result: PollResult): void {
    this.op(() => polled(this.state, worker, result), false);
  }

  stopped(worker: string, result: StopResult): void {
    this.op(() => stopped(this.state, worker, result), false);
  }

  // The host has learnt that a worker has exited, without being asked.
  workerExited(worker: string): void {
    this.op(() => workerExited(this.state, worker), false);
  }

  // Cold storage

  // The host has put an archived run's bundle, or failed to.
  coldStored(key: string, ok: boolean): void {
    this.op(() => stored(this.state, key, ok), false);
  }

  // The host has fetched a bundle, or failed to, which is a null body.
  coldLoaded(key: string, body: string | null): void {
    const { state } = this;
    const ok = this.op(() => loaded(state, key, body), false);
    for (const [conn, held] of [...state.held]) {
      if (!held.needs.delete(key)) continue;
      if (!ok) held.failed.add(key);
      if (held.needs.size === 0) this.drain(conn);
    }
  }

  closed(conn: ConnId): void {
    this.state.held.delete(conn);
    this.op(() => {
      this.state.topics.closed(conn);
      this.disconnect(conn);
    });
  }

  // Drops the calls a session's worker was waiting on, as its connection has
  // gone. It makes them again on its next one, where the numbers it gives its
  // requests start from the beginning.
  private releaseCalls(session: Session): void {
    const { state } = this;
    for (const [from, calls] of [...state.callers]) {
      if (session.running.has(from)) for (const waiter of [...calls]) release(state, waiter);
    }
  }

  private disconnect(conn: ConnId): void {
    const { state } = this;
    const id = state.workers.get(conn);
    if (id === undefined) return;
    state.workers.delete(conn);
    const session = state.sessions.get(id);
    if (!session) return;
    this.releaseCalls(session);
    const now = state.now();
    session.conn = null;
    session.checkAt = null;
    session.expiresAt = now + session.reconnectionTimeoutMs;
    state.sql.run(
      "UPDATE sessions SET disconnected_at = ?, executions = ? WHERE id = ?",
      now,
      session.executions,
      session.id,
    );
    state.touchSession(session);
  }

  // HTTP

  private checkVersion(expected: string | undefined): HttpResponse | null {
    const { config } = this.state;
    if (expected === undefined || expected === config.apiVersion) return null;
    // `server` is the old name of `engine`, still read by older CLIs.
    return failure(409, "version_mismatch", {
      engine: config.version,
      server: config.version,
      expected,
    });
  }

  // For the data plane, which workers reach with their session's token. Blobs
  // are served outside the engine, so this is public.
  authorizedForData(token: string | null, host?: string): boolean {
    return authenticate(this.state, token, host) !== null;
  }

  // For logs and metrics, which are kept by workspace: the workspaces, by
  // external id, whose entries a token may write and read. A session's token
  // reaches only its own workspace. Null for a token that isn't let in. With
  // them, when the token stops working, and the service token it is, if it's
  // one, so that a socket opened with it can be closed when it does.
  telemetryGrant(
    token: string | null,
    host?: string,
  ): { workspaces: "*" | string[]; expiresAt: number | null; token: string | null } | null {
    const access = authenticate(this.state, token, host);
    if (!access) return null;
    const until = {
      expiresAt: access.expiresAt ?? null,
      token: access.type === "service" ? access.principal!.externalId : null,
    };
    if (access.workspaces.includes("*")) return { workspaces: "*", ...until };
    const rows = this.state.sql.all<WorkspaceRow>(WORKSPACES);
    return {
      workspaces: rows
        .filter((row) => coversAny(access.workspaces, row.name))
        .map((row) => row.external_id),
      ...until,
    };
  }

  // What the project did in a period, or what was done in one of its
  // workspaces, by external id (see usage.ts). With it, a number that goes up
  // whenever something that's counted happens, so that what's keeping track
  // can tell there's more without counting again, and how many workers are
  // connected now.
  usage(from: number, to: number, workspace?: string): Usage {
    return usage(this.state, from, to, workspace);
  }

  get used(): number {
    return this.state.used;
  }

  get connected(): number {
    return this.state.workers.size;
  }

  // Puts the project on hold (see `Hold`), or takes it off, which gives out
  // what was waiting.
  setHold(value: Hold | null): void {
    const { state } = this;
    if ((value?.reason ?? null) === (state.hold?.reason ?? null)) return;
    this.op(() => {
      state.hold = value && { reason: value.reason };
      // Each queue says what's keeping its executions.
      state.topics.touchGroup(QUEUE_GROUP, "");
    }, false);
  }

  // What the engine needs fetched before it can answer this request, since it
  // can't wait for anything: Studio's keys, archived runs the request names, or
  // a check of the pool it asks about. The host fetches each, gives the results
  // to `fetched`, `coldLoaded` and `checked`, and asks again, until nothing's
  // needed. Then it makes the request as usual. A request is only let have
  // anything once the keys it might need to be authenticated are in.
  prefetch(request: HttpRequest): Need[] {
    const { state } = this;
    const bearer =
      bearerToken(request) ?? socketToken(request.headers["sec-websocket-protocol"]);
    const url = studioKeysUrl(state, bearer);
    if (url !== null) return [{ type: "url", url }];
    const access = authenticate(state, bearer, request.headers["host"]);
    if (!access) return [];
    const cold: Need[] = coldNeeds(state, requestRuns(request)).unloaded.map((key) => ({
      type: "cold",
      key,
    }));
    return [...cold, ...checkNeeds(state, request, access)];
  }

  checked(key: string, result: CheckResult): void {
    checked(this.state, key, result);
  }

  // Whether an archived run the request names isn't loaded. If one isn't, it's
  // asked for, so that trying again can succeed.
  private unavailable(runs: string[]): boolean {
    const { state } = this;
    const { unloaded } = coldNeeds(state, runs);
    if (unloaded.length === 0) return false;
    this.op(() => {
      for (const run of unloaded) fetchBundle(state, run);
    }, false);
    return true;
  }

  // A status of 0 for a fetch that failed outright.
  fetched(_url: string, status: number, body: string): void {
    this.op(() => studioKeysFetched(this.state, status, body));
  }

  http(request: HttpRequest): HttpResponse {
    const { state } = this;
    // Someone who opens the engine in a browser wants their project, which is
    // in Studio. Studio finds it from the host, which names one project.
    // Clients never ask for the root.
    const { studioUrl } = state.config;
    if (
      studioUrl &&
      request.method === "GET" &&
      request.path === "/" &&
      (request.headers["accept"] ?? "").includes("text/html")
    ) {
      const host = encodeURIComponent(request.headers["host"] ?? "");
      return { status: 302, headers: { location: `${studioUrl}/open?host=${host}` } };
    }
    const version = this.checkVersion(request.headers["x-api-version"]);
    if (version) return version;
    const data = request.path === "/logs" || request.path === "/metrics";
    const access = authenticate(state, bearerToken(request), request.headers["host"]);
    // A session's token is only for what a worker reaches with it: the data
    // plane, and topics, as a launched worker looks its workspace up by name
    // with the token it was launched with.
    const topic = request.path.startsWith("/topics/");
    if (!access || (access.type === "session" && !data && !topic)) {
      return failure(401, "unauthorized");
    }

    if (request.path.startsWith("/topics/")) {
      if (request.method !== "GET") return { status: 405 };
      const path = decodeURIComponent(request.path.slice("/topics/".length));
      if (this.unavailable(requestRuns(request))) return failure(503, "unavailable");
      const value = state.topics.capture(path, access.workspaces);
      if (value === "forbidden") return failure(403, "forbidden");
      return value === undefined ? failure(404, "not_found") : json(200, value);
    }
    // Hosts serve these with `@coflux/data`, asking `telemetryGrant` first. This
    // is for one that doesn't, where workers flush to them regardless.
    if (data) return json(200, { ok: true });

    const name = /^\/api\/(\w+)$/.exec(request.path)?.[1];
    if (name === "discover" && request.method === "GET") {
      return json(200, {
        version: state.config.version,
        api_version: state.config.apiVersion,
        access: { workspaces: access.workspaces },
        hold: state.hold,
        // What a pool can be made with here, which is a matter of where the
        // engine runs (Cloud only reaches launchers over HTTP).
        launcherTypes: state.config.launcherTypes ?? [],
        launcherEndpoints: state.config.launcherEndpoints !== false,
        // And what a pool's role can be set up to trust, if the host signs
        // tokens for its launches.
        identityIssuer: state.config.identityIssuer ?? null,
      });
    }
    if (name === "search" && request.method === "GET") {
      const workspace = liveWorkspace(state, request.query["workspaceId"]);
      if (!workspace) return failure(404, "not_found");
      if (!coversAny(access.workspaces, workspace.name)) return failure(403, "forbidden");
      return json(200, { matches: search(state, workspace.id, request.query["query"] ?? "") });
    }
    if (request.method !== "POST" || name === undefined) return failure(404, "not_found");
    const body = parseBody(request.body);
    if (body === null) return failure(400, "bad_request", "invalid_json");
    const ifMatch = request.headers["if-match"]?.trim().replace(/^"|"$/g, "") ?? null;
    const runs = requestRuns(request);
    if (this.unavailable(runs)) return failure(503, "unavailable");
    // Nothing to roll back if one of these fails, so nothing to rebuild.
    if (READ_ONLY.has(name)) return operation(state, name, body, access, ifMatch);
    return this.op(() => {
      // Reading an input reads its bundle. Anything else that names an
      // archived run may change it, so the run comes back first.
      if (name !== "get_input") {
        for (const run of coldNeeds(state, runs).archived) rehydrate(state, run);
      }
      state.actor = access.principal;
      try {
        return operation(state, name, body, access, ifMatch);
      } finally {
        state.actor = null;
      }
    });
  }
}

const WAKE_RETRY_MIN_MS = 1000;
const WAKE_RETRY_MAX_MS = 60_000;

const READ_ONLY = new Set([
  "get_input",
  "get_catalog",
  "get_catalog_versions",
  "get_pools",
  "check_pool",
  "get_pool_versions",
]);

// A pool check is answered from what its launcher said, which only the host
// can ask, so it's asked for here, for a pool the caller may see that has no
// result waiting. One that can't get as far as asking is answered without. So
// are the checks of what a save would leave pools as, before it's made.
function checkNeeds(state: State, request: HttpRequest, access: Access): Need[] {
  if (request.method !== "POST" || !request.path.startsWith("/api/")) return [];
  if (access.type === "session") return [];
  const body = parseBody(request.body);
  const workspace = body && liveWorkspace(state, body["workspaceId"]);
  if (!workspace || !coversAny(access.workspaces, workspace.name)) return [];
  if (request.path !== "/api/check_pool") {
    const ifMatch = request.headers["if-match"]?.trim().replace(/^"|"$/g, "") ?? null;
    const operation = request.path.slice("/api/".length);
    return poolChecksNeeded(state, operation, body, ifMatch).map((check) => ({
      type: "check",
      key: check.key,
      ...check.request,
    }));
  }
  const name = body["poolName"];
  const check = typeof name === "string" ? poolCheck(state, workspace.id, name) : undefined;
  if (!check || !("key" in check) || hasCheck(state, check.key)) return [];
  return [{ type: "check", key: check.key, ...check.request }];
}

// A request's body is a JSON object, or it's malformed.
function parseBody(text: string): Record<string, never> | null {
  try {
    const body = JSON.parse(text || "{}") as unknown;
    return isObject(body as Json) ? (body as Record<string, never>) : null;
  } catch {
    return null;
  }
}

// Revoking a token closes its connections, so this is for one that's somehow
// still open: one restored with a token revoked in the meantime.
function tokenRevoked(state: State, token: string): boolean {
  return !state.sql.get(
    "SELECT 1 AS found FROM tokens WHERE external_id = ? AND revoked_at IS NULL",
    token,
  );
}

// The fields of API requests that name something in a run.
const RUN_FIELDS: { [operation: string]: string } = {
  rerun_step: "stepId",
  cancel_execution: "executionId",
  get_input: "inputId",
  respond_input: "inputId",
  dismiss_input: "inputId",
};

// The run a request names: the one a topic is about, or the one an operation
// acts on.
function requestRuns(request: HttpRequest): string[] {
  try {
    if (request.path.startsWith("/topics/")) {
      const run = runInPath(decodeURIComponent(request.path.slice("/topics/".length)));
      return run === null ? [] : [run];
    }
    const field = RUN_FIELDS[/^\/api\/(\w+)$/.exec(request.path)?.[1] ?? ""];
    if (field === undefined) return [];
    const id = (JSON.parse(request.body || "{}") as { [key: string]: unknown })[field];
    const run = typeof id === "string" ? /^([^:/]+)[:/]/.exec(id)?.[1] : undefined;
    return run === undefined ? [] : [run];
  } catch {
    return [];
  }
}

// The run a topic subscription is for, if it's for one.
function subscribedRun(text: string): string[] {
  let frame: unknown;
  try {
    frame = JSON.parse(text);
  } catch {
    return [];
  }
  if (!Array.isArray(frame) || frame[0] !== 2) return [];
  const path = Array.isArray(frame[2]) ? frame[2].join("/") : String(frame[2]);
  const run = runInPath(path);
  return run === null ? [] : [run];
}

function bearerToken(request: HttpRequest): string | null {
  return /^Bearer (.+)$/.exec(request.headers["authorization"] ?? "")?.[1]?.trim() ?? null;
}

// The token a socket's client offered as a subprotocol, in base64url after the
// prefix, as a browser can't set a socket's headers.
export function socketToken(protocols: string | undefined, prefix = "bearer."): string | null {
  const found = (protocols ?? "")
    .split(",")
    .map((p) => p.trim())
    .find((p) => p.startsWith(prefix));
  return found ? decodeBase64Url(found.slice(prefix.length)) : null;
}
