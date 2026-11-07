import { type HttpRequest, type HttpResponse, failure, json, operation } from "./api.ts";
import { authenticate, studioKeysFetched, studioKeysUrl } from "./auth.ts";
import { decodeBase64Url, sha256 } from "./hash.ts";
import type { Attachment, ConnId, Host } from "./host.ts";
import { abandon, admit, expireWaiter, index, queuedFrom, release } from "./lifecycle.ts";
import { hold } from "./limits.ts";
import { track, trackDeferrable } from "./reuse.ts";
import { migrations } from "./schema.ts";
import { LIVENESS_TIMEOUT_MS, assign, sessionFor, writeSeen } from "./scheduler.ts";
import { migrate } from "./sql/migrate.ts";
import { type EngineConfig, type Session, State, type Tags } from "./state.ts";
import { loadStreams } from "./streams.ts";
import { Topics } from "./topics.ts";
import { route } from "./views.ts";
import { type WorkerMessage, workerMessage } from "./worker.ts";
import { loadWorkspaces } from "./workspaces.ts";

export type { EngineConfig, HttpRequest, HttpResponse };

export type Upgrade =
  | { ok: true; protocol: string | null; attachment: Attachment }
  | { ok: false; response: HttpResponse };

export class Engine {
  private readonly state: State;

  constructor(host: Host, config: EngineConfig) {
    migrate(host.sql, migrations);
    this.state = new State(host, config);
    const { state } = this;
    state.topics = new Topics(
      (path, scopes) => route(state, path, scopes),
      (effect) => state.effects.push(effect),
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
    const now = state.now();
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
      created_at: number;
    }>(
      `SELECT id, external_id, secret_hash, workspace_id, provides, accepts, targets, concurrency,
         activation_timeout_ms, reconnection_timeout_ms, activated_at,
         disconnected_at, seen_at, executions, created_at
       FROM sessions WHERE expired_at IS NULL`,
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
        draining: false,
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
      });
    }

    for (const { id, attachment } of state.host.connections()) {
      const a = attachment as
        | { kind: "worker"; session: number }
        | { kind: "worker-pending" }
        | { kind: "topics"; subscriptions: Record<string, string>; workspaces?: string[] };
      if (a.kind === "worker") {
        const session = state.sessions.get(a.session);
        if (!session) {
          state.close(id, "session_invalid");
          continue;
        }
        session.conn = id;
        session.expiresAt = null;
        state.workers.set(id, session.id);
      } else if (a.kind === "topics") {
        state.topics.restore(id, a.subscriptions, a.workspaces);
      }
    }

    for (const row of sql.all<{
      run_id: number;
      step: number;
      attempt: number;
      workspace_id: number;
      execute_after: number | null;
      session_id: number | null;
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
         e.ordinal, e.created_at, r.external_id, s.module, s.target, s.type, s.parent_step,
         s.arguments, s.options,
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
          session.running.set(id, false);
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
      });
    }

    loadStreams(state);
  }

  // Runs an event as one transaction. Effects go out only once it has committed.
  // If it fails, what's in memory may disagree with the rolled-back database, so
  // memory is rebuilt rather than trusted.
  private op<T>(fn: () => T): T {
    const { state } = this;
    const before = state.effects.length;
    try {
      const result = state.sql.transaction(() => {
        const value = fn();
        assign(state);
        return value;
      });
      state.topics.flush();
      this.reschedule();
      this.flushEffects();
      return result;
    } catch (error) {
      state.effects.length = before;
      this.load();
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
    const next = at === Infinity ? null : at;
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
    this.op(() => {
      const { state } = this;
      const now = state.now();
      for (const session of [...state.sessions.values()]) {
        this.checkLiveness(session, now);
        if (session.expiresAt !== null && session.expiresAt <= now) {
          state.sql.run("UPDATE sessions SET expired_at = ? WHERE id = ?", now, session.id);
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
    });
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
    const protocols = (request.headers["sec-websocket-protocol"] ?? "")
      .split(",")
      .map((p) => p.trim());
    const version = this.checkVersion(request.query["version"]);
    if (version) return { ok: false, response: version };

    const token = (prefix: string) => {
      const found = protocols.find((p) => p.startsWith(prefix));
      return found ? decodeBase64Url(found.slice(prefix.length)) : null;
    };

    if (request.path === "/worker") {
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
        attachment: { kind: "topics", subscriptions: {}, workspaces: access.workspaces },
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
    };
    if (a.kind === "topics") this.state.topics.grant(conn, a.workspaces ?? ["*"]);
    if (a.kind !== "worker-pending") return;
    this.op(() => this.resume(conn, a.token, a.workspace));
  }

  private resume(conn: ConnId, token: string | null, workspace: string | null): void {
    const { state } = this;
    const [externalId, secret] = (token ?? "").split(".");
    const id = state.sessionIds.get(externalId ?? "");
    const session = id === undefined ? undefined : state.sessions.get(id);
    if (!session || !secret || sha256(secret) !== session.secretHash) {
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

    if (session.conn !== null) {
      state.workers.delete(session.conn);
      state.close(session.conn, "replaced");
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
    session.draining = false;
    session.lastSeenAt = now;
    session.seenWrittenAt = now;
    if (session.running.size > 0) session.checkAt = now + LIVENESS_TIMEOUT_MS;
    state.workers.set(conn, session.id);
    state.touchSessions(session.workspaceId);
    state.effects.push({
      type: "attach",
      conn,
      attachment: { kind: "worker", session: session.id },
    });
    state.send(conn, [0, session.externalId, [...session.running.keys()]]);
  }

  message(conn: ConnId, text: string): void {
    const { state } = this;
    const sessionId = state.workers.get(conn);
    if (sessionId === undefined) {
      this.op(() => state.topics.message(conn, text));
      return;
    }
    const session = state.sessions.get(sessionId)!;
    session.lastSeenAt = state.now();
    this.op(() => workerMessage(state, session, JSON.parse(text) as WorkerMessage));
  }

  closed(conn: ConnId): void {
    this.op(() => {
      this.state.topics.closed(conn);
      this.disconnect(conn);
    });
  }

  private disconnect(conn: ConnId): void {
    const { state } = this;
    const id = state.workers.get(conn);
    if (id === undefined) return;
    state.workers.delete(conn);
    const session = state.sessions.get(id);
    if (!session) return;
    for (const [from, calls] of [...state.callers]) {
      if (session.running.has(from)) for (const waiter of [...calls]) release(state, waiter);
    }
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
    state.touchSessions(session.workspaceId);
  }

  // HTTP

  private checkVersion(expected: string | undefined): HttpResponse | null {
    const { config } = this.state;
    if (expected === undefined || expected === config.apiVersion) return null;
    return failure(409, "version_mismatch", { server: config.version, expected });
  }

  // For the data plane, which workers reach with their session's token. Blobs
  // are served outside the engine, so this is public.
  authorizedForData(token: string | null, host?: string): boolean {
    return authenticate(this.state, token, host) !== null;
  }

  // A URL the engine needs fetched before it can answer this request, or null.
  // The host fetches it and gives the result to `fetched`, then makes the
  // request as usual. It's how Studio's keys are got without awaiting.
  prefetch(request: HttpRequest): string | null {
    const bearer =
      bearerToken(request) ??
      (request.headers["sec-websocket-protocol"] ?? "")
        .split(",")
        .map((p) => p.trim())
        .filter((p) => p.startsWith("bearer."))
        .map((p) => decodeBase64Url(p.slice("bearer.".length)))[0] ??
      null;
    return studioKeysUrl(this.state, bearer);
  }

  // A status of 0 for a fetch that failed outright.
  fetched(_url: string, status: number, body: string): void {
    this.op(() => studioKeysFetched(this.state, status, body));
  }

  http(request: HttpRequest): HttpResponse {
    const { state } = this;
    const version = this.checkVersion(request.headers["x-api-version"]);
    if (version) return version;
    const data = request.path === "/logs" || request.path === "/metrics";
    const access = authenticate(state, bearerToken(request), request.headers["host"]);
    // A session's token is only for what a worker reaches with it.
    if (!access || (access.type === "session" && !data)) return failure(401, "unauthorized");

    if (request.path.startsWith("/topics/")) {
      if (request.method !== "GET") return { status: 405 };
      const path = decodeURIComponent(request.path.slice("/topics/".length));
      const value = state.topics.capture(path, access.workspaces);
      if (value === "forbidden") return failure(403, "forbidden");
      return value === undefined ? failure(404, "not_found") : json(200, value);
    }
    // The data plane isn't built yet. Workers flush to these regardless.
    if (data) return json(200, { ok: true });

    const name = /^\/api\/(\w+)$/.exec(request.path)?.[1];
    if (name === "discover" && request.method === "GET") {
      return json(200, {
        version: state.config.version,
        api_version: state.config.apiVersion,
        access: { workspaces: access.workspaces },
      });
    }
    if (request.method !== "POST" || name === undefined) return failure(404, "not_found");
    const body = JSON.parse(request.body || "{}") as Record<string, never>;
    const ifMatch = request.headers["if-match"]?.trim().replace(/^"|"$/g, "") ?? null;
    return this.op(() => {
      state.actor = access.principal;
      try {
        return operation(state, name, body, access, ifMatch);
      } finally {
        state.actor = null;
      }
    });
  }
}

function bearerToken(request: HttpRequest): string | null {
  return /^Bearer (.+)$/.exec(request.headers["authorization"] ?? "")?.[1]?.trim() ?? null;
}
