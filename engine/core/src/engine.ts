import { decodeBase64Url, sha256 } from "./hash.ts";
import type { Attachment, ConnId, Effect, Host } from "./host.ts";
import { migrations } from "./schema.ts";
import { migrate } from "./sql/migrate.ts";
import { type Json, Topics, type TopicSource } from "./topics.ts";

export interface EngineConfig {
  version: string;
  apiVersion: string;
  requireAuth: boolean;
  superTokenHash: string | null;
}

export interface HttpRequest {
  method: string;
  path: string;
  query: Record<string, string>;
  headers: Record<string, string | undefined>;
  body: string;
}

export interface HttpResponse {
  status: number;
  body?: string;
  headers?: Record<string, string>;
}

export type Upgrade =
  | { ok: true; protocol: string | null; attachment: Attachment }
  | { ok: false; response: HttpResponse };

interface Session {
  id: number;
  externalId: string;
  secretHash: string;
  workspaceId: number;
  targets: Set<string>;
  concurrency: number;
  draining: boolean;
  conn: ConnId | null;
  // execution external id -> whether the worker has reported it
  running: Map<string, boolean>;
  // When this session gives up, if nothing is connected to it.
  expiresAt: number | null;
  reconnectionTimeoutMs: number;
}

interface Queued {
  runId: number;
  runExternalId: string;
  step: number;
  attempt: number;
  workspaceId: number;
  module: string;
  target: string;
  arguments: string;
  executeAfter: number | null;
}

interface Waiter {
  conn: ConnId;
  requestId: number;
  handles: string[];
  expiresAt: number | null;
}

interface ExecutionRow {
  run_id: number;
  step: number;
  attempt: number;
  workspace_id: number;
  execute_after: number | null;
  session_id: number | null;
  assigned_at: number | null;
  result: string | null;
  result_at: number | null;
  completion_kind: string | null;
  completed_at: number | null;
  created_at: number;
}

const ID_CHARS = "bcdfghjklmnpqrstvwxyzBCDFGHJKLMNPQRSTVWXYZ23456789";
const SESSION_ID_LENGTH = 12;
const SECRET_LENGTH = 24;
const DEFAULT_ACTIVATION_TIMEOUT_MS = 600_000;
const DEFAULT_RECONNECTION_TIMEOUT_MS = 30_000;

const json = (status: number, value: unknown): HttpResponse => ({
  status,
  body: JSON.stringify(value),
  headers: { "content-type": "application/json" },
});
const failure = (status: number, error: string, details?: unknown) =>
  json(status, details === undefined ? { error } : { error, details });

const targetKey = (workspaceId: number, module: string, target: string) =>
  `${workspaceId}\0${module}\0${target}`;

const COMPLETION_KINDS: Record<string, string> = {
  value: "completed",
  error: "errored",
  abandoned: "abandoned",
  crashed: "crashed",
  timeout: "timeout",
};

function parseExecutionId(id: string) {
  const [run, step, attempt] = id.split(":");
  return { run: run!, step: Number(step), attempt: Number(attempt) };
}

type Stored = { [key: string]: Json };

// What a worker sends for a reference, with what a reader needs filled in.
function formatReference(reference: Json[], sql: Host["sql"]): Json {
  switch (reference[0]) {
    case "fragment": {
      const [, format, blobKey, size, metadata] = reference;
      return { type: "fragment", format, blobKey, size, metadata } as Stored;
    }
    case "execution": {
      const id = reference[1] as string;
      const { run, step } = parseExecutionId(id);
      const row = sql.get<{ module: string; target: string }>(
        `SELECT s.module, s.target FROM steps s JOIN runs r ON r.id = s.run_id
         WHERE r.external_id = ? AND s.number = ?`,
        run,
        step,
      );
      return {
        type: "execution",
        executionId: id,
        module: row?.module ?? null,
        target: row?.target ?? null,
      };
    }
    default:
      return { type: reference[0] as string, id: reference[1] ?? null };
  }
}

function wireReference(reference: Stored): Json[] {
  switch (reference["type"]) {
    case "fragment":
      return [
        "fragment",
        reference["format"]!,
        reference["blobKey"]!,
        reference["size"]!,
        reference["metadata"]!,
      ];
    case "execution":
      return [
        "execution",
        reference["executionId"]!,
        reference["module"]!,
        reference["target"]!,
      ];
    default:
      return [reference["type"] as string, reference["id"]!];
  }
}

function formatValue(value: Json[], sql: Host["sql"]): Json {
  if (value[0] === "raw") {
    const references = (value[2] as Json[][]).map((r) => formatReference(r, sql));
    return { type: "raw", data: value[1]!, references };
  }
  const references = (value[3] as Json[][]).map((r) => formatReference(r, sql));
  return { type: "blob", key: value[1]!, size: value[2]!, references };
}

function wireValue(value: Stored): Json[] {
  const references = (value["references"] as Stored[]).map(wireReference);
  return value["type"] === "raw"
    ? ["raw", value["data"]!, references]
    : ["blob", value["key"]!, value["size"]!, references];
}

export class Engine {
  private effects: Effect[] = [];
  private sessions = new Map<number, Session>();
  private sessionIds = new Map<string, number>();
  // Connection -> session, for worker connections.
  private workers = new Map<ConnId, number>();
  // target key -> what's waiting for it, oldest first
  private queues = new Map<string, Queued[]>();
  private delayed: Queued[] = [];
  private wakeAt: number | null = null;
  // Calls blocked on a result, by execution. A worker re-sends these when its
  // connection drops, but not across hibernation, where the connection stays up.
  // TODO: make these rebuildable, or a quiet worker's wait is lost.
  private waiting = new Map<string, Waiter[]>();
  private readonly topics: Topics;

  constructor(
    private readonly host: Host,
    private readonly config: EngineConfig,
  ) {
    migrate(host.sql, migrations);
    this.topics = new Topics(
      (path) => this.route(path),
      (effect) => this.effects.push(effect),
    );
    this.load();
    this.reschedule();
    this.flushEffects();
  }

  // Rebuilds everything in memory from what survives: the database, and the
  // sockets the host is holding. It's what happens after hibernation, and it has
  // to scale with active work rather than history.
  private load(): void {
    const { sql } = this.host;
    this.sessions.clear();
    this.sessionIds.clear();
    this.workers.clear();
    this.queues.clear();
    this.delayed = [];
    this.waiting.clear();

    for (const row of sql.all<{
      id: number;
      external_id: string;
      secret_hash: string;
      workspace_id: number;
      targets: string | null;
      concurrency: number;
      activation_timeout_ms: number;
      reconnection_timeout_ms: number;
      activated_at: number | null;
      disconnected_at: number | null;
      created_at: number;
    }>(
      `SELECT id, external_id, secret_hash, workspace_id, targets, concurrency,
         activation_timeout_ms, reconnection_timeout_ms, activated_at,
         disconnected_at, created_at
       FROM sessions WHERE expired_at IS NULL`,
    )) {
      this.addSession({
        id: row.id,
        externalId: row.external_id,
        secretHash: row.secret_hash,
        workspaceId: row.workspace_id,
        targets: new Set<string>(row.targets ? JSON.parse(row.targets) : []),
        concurrency: row.concurrency,
        draining: false,
        conn: null,
        running: new Map(),
        expiresAt:
          row.activated_at === null
            ? row.created_at + row.activation_timeout_ms
            : (row.disconnected_at ?? this.host.now()) + row.reconnection_timeout_ms,
        reconnectionTimeoutMs: row.reconnection_timeout_ms,
      });
    }

    for (const { id, attachment } of this.host.connections()) {
      const a = attachment as
        | { kind: "worker"; session: number }
        | { kind: "worker-pending" }
        | { kind: "topics"; subscriptions: Record<string, string> };
      if (a.kind === "worker") {
        const session = this.sessions.get(a.session);
        if (!session) {
          this.effects.push({
            type: "close",
            conn: id,
            code: 4000,
            reason: "session_invalid",
          });
          continue;
        }
        session.conn = id;
        session.expiresAt = null;
        this.workers.set(id, session.id);
      } else if (a.kind === "topics") {
        this.topics.restore(id, a.subscriptions);
      }
    }

    for (const row of sql.all<ExecutionRow & { external_id: string } & StepColumns>(
      `SELECT e.*, r.external_id, s.module, s.target, s.arguments
       FROM executions e
       JOIN runs r ON r.id = e.run_id
       JOIN steps s ON s.run_id = e.run_id AND s.number = e.step
       WHERE e.completed_at IS NULL
       ORDER BY e.created_at`,
    )) {
      if (row.session_id === null) {
        this.enqueue({
          runId: row.run_id,
          runExternalId: row.external_id,
          step: row.step,
          attempt: row.attempt,
          workspaceId: row.workspace_id,
          module: row.module,
          target: row.target,
          arguments: row.arguments,
          executeAfter: row.execute_after,
        });
      } else if (row.result === null || row.completed_at === null) {
        const id = `${row.external_id}:${row.step}:${row.attempt}`;
        this.sessions.get(row.session_id)?.running.set(id, false);
      }
    }
  }

  private addSession(session: Session): void {
    this.sessions.set(session.id, session);
    this.sessionIds.set(session.externalId, session.id);
  }

  private enqueue(queued: Queued): void {
    if (queued.executeAfter !== null && queued.executeAfter > this.host.now()) {
      this.delayed.push(queued);
      return;
    }
    const key = targetKey(queued.workspaceId, queued.module, queued.target);
    const queue = this.queues.get(key);
    if (queue) queue.push(queued);
    else this.queues.set(key, [queued]);
  }

  private generateId(prefix: string, table: string, length: number): string {
    for (let size = length; ; size++) {
      for (let attempt = 0; attempt < 3; attempt++) {
        const bytes = this.host.random(size);
        const id =
          prefix + Array.from(bytes, (b) => ID_CHARS[b % ID_CHARS.length]).join("");
        const taken = this.host.sql.get(
          `SELECT 1 AS found FROM ${table} WHERE external_id = ?`,
          id,
        );
        if (!taken) return id;
      }
    }
  }

  // Runs an event as one transaction. Effects go out only once it has committed.
  // If it fails, what's in memory may disagree with the rolled-back database, so
  // memory is rebuilt rather than trusted.
  private op<T>(fn: () => T): T {
    const before = this.effects.length;
    try {
      const result = this.host.sql.transaction(() => {
        const value = fn();
        this.assign();
        return value;
      });
      this.topics.flush();
      this.reschedule();
      this.flushEffects();
      return result;
    } catch (error) {
      this.effects.length = before;
      this.load();
      throw error;
    }
  }

  private flushEffects(): void {
    if (this.effects.length === 0) return;
    const effects = this.effects;
    this.effects = [];
    this.host.dispatch(effects);
  }

  private send(conn: ConnId, frame: Json): void {
    this.effects.push({ type: "send", conn, frame: JSON.stringify(frame) });
  }

  private command(conn: ConnId, command: string, params: Json[]): void {
    this.send(conn, [1, { command, params }]);
  }

  private close(conn: ConnId, reason: string): void {
    this.effects.push({ type: "close", conn, code: 4000, reason });
  }

  // Timers

  private reschedule(): void {
    const deadlines: number[] = [];
    for (const session of this.sessions.values()) {
      if (session.expiresAt !== null) deadlines.push(session.expiresAt);
    }
    for (const queued of this.delayed) deadlines.push(queued.executeAfter!);
    for (const waiters of this.waiting.values()) {
      for (const { expiresAt } of waiters) {
        if (expiresAt !== null) deadlines.push(expiresAt);
      }
    }
    const at = deadlines.length > 0 ? Math.min(...deadlines) : null;
    // Setting the timer can cost a write, so only say when it's changed.
    if (at !== this.wakeAt) {
      this.wakeAt = at;
      this.effects.push({ type: "wakeAt", at });
    }
  }

  wake(): void {
    this.op(() => {
      const now = this.host.now();
      for (const session of [...this.sessions.values()]) {
        if (session.expiresAt !== null && session.expiresAt <= now) {
          this.expireSession(session);
        }
      }
      const due = this.delayed.filter((q) => q.executeAfter! <= now);
      this.delayed = this.delayed.filter((q) => q.executeAfter! > now);
      for (const queued of due) this.enqueue(queued);
      for (const waiters of [...this.waiting.values()]) {
        for (const waiter of [...waiters]) {
          if (waiter.expiresAt !== null && waiter.expiresAt <= now) {
            this.release(waiter);
            this.send(waiter.conn, [2, waiter.requestId, null]);
          }
        }
      }
    });
  }

  // Whether losing this engine's memory would lose nothing: what lets an idle
  // project be unloaded, and what the tests hold the engine to.
  quiescent(): boolean {
    if (this.delayed.length > 0 || this.waiting.size > 0) return false;
    for (const session of this.sessions.values()) {
      if (session.running.size > 0) return false;
    }
    for (const queue of this.queues.values()) {
      for (const queued of queue) {
        if (this.sessionFor(queued)) return false;
      }
    }
    return true;
  }

  idle(): boolean {
    return this.quiescent() && this.host.connections().length === 0;
  }

  // Scheduling

  private sessionFor(queued: Queued): Session | null {
    const key = targetKey(queued.workspaceId, queued.module, queued.target);
    let best: Session | null = null;
    for (const session of this.sessions.values()) {
      if (session.conn === null || session.draining) continue;
      if (!session.targets.has(key)) continue;
      const full =
        session.concurrency > 0 && session.running.size >= session.concurrency;
      if (full) continue;
      if (!best || session.running.size < best.running.size) best = session;
    }
    return best;
  }

  private assign(): void {
    for (const [key, queue] of this.queues) {
      while (queue.length > 0) {
        const session = this.sessionFor(queue[0]!);
        if (!session) break;
        this.assignTo(queue.shift()!, session);
      }
      if (queue.length === 0) this.queues.delete(key);
    }
  }

  private assignTo(queued: Queued, session: Session): void {
    const { runExternalId, step, attempt } = queued;
    const now = this.host.now();
    this.host.sql.run(
      `UPDATE executions SET session_id = ?, assigned_at = ?
       WHERE run_id = ? AND step = ? AND attempt = ?`,
      session.id,
      now,
      queued.runId,
      step,
      attempt,
    );
    const id = `${runExternalId}:${step}:${attempt}`;
    session.running.set(id, false);
    const workspace = this.host.sql.get<{ external_id: string }>(
      "SELECT external_id FROM workspaces WHERE id = ?",
      queued.workspaceId,
    )!;
    this.command(session.conn!, "execute", [
      id,
      queued.module,
      queued.target,
      (JSON.parse(queued.arguments) as Stored[]).map(wireValue),
      runExternalId,
      workspace.external_id,
      0,
      null,
      {},
    ]);
    this.touchStep(queued.runId, runExternalId, workspace.external_id, step);
  }

  private touchStep(
    runId: number,
    runExternalId: string,
    workspace: string,
    step: number,
  ): void {
    this.topics.touch(
      `workspaces/${workspace}/runs/${runExternalId}`,
      `${runExternalId}:${step}`,
    );
  }

  private expireSession(session: Session): void {
    this.host.sql.run(
      "UPDATE sessions SET expired_at = ? WHERE id = ?",
      this.host.now(),
      session.id,
    );
    for (const id of session.running.keys()) this.finish(id, { type: "abandoned" });
    this.sessions.delete(session.id);
    this.sessionIds.delete(session.externalId);
  }

  private executionKey(id: string) {
    const { run, step, attempt } = parseExecutionId(id);
    const row = this.host.sql.get<{ id: number }>(
      "SELECT id FROM runs WHERE external_id = ?",
      run,
    );
    return row && { runId: row.id, run, step, attempt };
  }

  private workspaceOf(runId: number, step: number, attempt: number): string {
    return this.host.sql.get<{ external_id: string }>(
      `SELECT w.external_id FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ? AND e.step = ? AND e.attempt = ?`,
      runId,
      step,
      attempt,
    )!.external_id;
  }

  private recordResult(id: string, result: { [key: string]: Json }): void {
    const key = this.executionKey(id);
    if (!key) return;
    this.host.sql.run(
      `UPDATE executions SET result = ?, result_at = ?
       WHERE run_id = ? AND step = ? AND attempt = ? AND result IS NULL`,
      JSON.stringify({ createdBy: null, ...result }),
      this.host.now(),
      key.runId,
      key.step,
      key.attempt,
    );
    this.touchStep(
      key.runId,
      key.run,
      this.workspaceOf(key.runId, key.step, key.attempt),
      key.step,
    );
    this.notifyWaiters(id);
  }

  private release(waiter: Waiter): void {
    for (const handle of waiter.handles) {
      const waiters = this.waiting.get(handle)?.filter((w) => w !== waiter) ?? [];
      if (waiters.length > 0) this.waiting.set(handle, waiters);
      else this.waiting.delete(handle);
    }
  }

  private notifyWaiters(id: string): void {
    for (const waiter of this.waiting.get(id) ?? []) {
      const outcome = this.outcome(id);
      if (!outcome) continue;
      this.release(waiter);
      this.send(waiter.conn, [
        2,
        waiter.requestId,
        { winner: waiter.handles.indexOf(id), ...outcome },
      ]);
    }
  }

  // The result of an execution as `select` reports it, once it has one.
  private outcome(id: string): Stored | null {
    const key = this.executionKey(id);
    if (!key) return { status: "not_found" };
    const row = this.host.sql.get<{ result: string | null }>(
      "SELECT result FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
      key.runId,
      key.step,
      key.attempt,
    );
    if (!row?.result) return null;
    const result = JSON.parse(row.result) as Stored;
    switch (result["type"]) {
      case "value":
        return { status: "ok", value: wireValue(result["value"] as Stored) };
      case "error": {
        const error = result["error"] as Stored;
        return {
          status: "error",
          error: { type: error["type"]!, message: error["message"]! },
        };
      }
      default:
        return { status: result["type"] as string };
    }
  }

  private select(session: Session, message: WorkerMessage): void {
    const [handles, from, timeoutMs] = message.params as [Stored[], string, number | null];
    const reply = (value: Json) => this.send(session.conn!, [2, message.id!, value]);
    if (!session.running.has(from)) return this.close(session.conn!, "execution_invalid");
    if (handles.some((h) => h["type"] !== "execution")) {
      return this.send(session.conn!, [3, message.id!, "not_implemented"]);
    }
    const ids = handles.map((h) => h["id"] as string);
    for (const [index, id] of ids.entries()) {
      const outcome = this.outcome(id);
      if (outcome) return reply({ winner: index, ...outcome });
    }
    if (timeoutMs === 0) return reply(null);
    const waiter: Waiter = {
      conn: session.conn!,
      requestId: message.id!,
      handles: ids,
      expiresAt: timeoutMs === null ? null : this.host.now() + timeoutMs,
    };
    for (const id of ids) {
      this.waiting.set(id, [...(this.waiting.get(id) ?? []), waiter]);
    }
  }

  private submit(session: Session, message: WorkerMessage): void {
    const [module, target, type, args, parent] = message.params as [
      string,
      string,
      string,
      Json[][],
      string,
    ];
    if (!session.running.has(parent)) return this.close(session.conn!, "execution_invalid");
    const key = this.executionKey(parent)!;
    const { number } = this.host.sql.get<{ number: number }>(
      "SELECT MAX(number) + 1 AS number FROM steps WHERE run_id = ?",
      key.runId,
    )!;
    const now = this.host.now();
    const argumentsJson = JSON.stringify(args.map((a) => formatValue(a, this.host.sql)));
    this.host.sql.run(
      `INSERT INTO steps (run_id, number, parent_step, parent_attempt, module, target,
         type, arguments, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      key.runId,
      number,
      key.step,
      key.attempt,
      module,
      target,
      type,
      argumentsJson,
      now,
    );
    this.host.sql.run(
      `INSERT INTO executions (run_id, step, attempt, workspace_id, created_at)
       VALUES (?, ?, 1, ?, ?)`,
      key.runId,
      number,
      session.workspaceId,
      now,
    );
    this.enqueue({
      runId: key.runId,
      runExternalId: key.run,
      step: number,
      attempt: 1,
      workspaceId: session.workspaceId,
      module,
      target,
      arguments: argumentsJson,
      executeAfter: null,
    });
    const workspace = this.workspaceOf(key.runId, key.step, key.attempt);
    this.touchStep(key.runId, key.run, workspace, number);
    this.touchStep(key.runId, key.run, workspace, key.step);
    this.send(session.conn!, [2, message.id!, [`${key.run}:${number}:1`, module, target]]);
  }

  // The worker has let go of an execution, or the server has given up on it.
  private finish(id: string, fallback: { [key: string]: Json }): void {
    const key = this.executionKey(id);
    if (!key) return;
    const row = this.host.sql.get<{ result: string | null }>(
      "SELECT result FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
      key.runId,
      key.step,
      key.attempt,
    );
    if (!row) return;
    if (row.result === null) this.recordResult(id, fallback);
    const type =
      row.result === null
        ? (fallback["type"] as string)
        : (JSON.parse(row.result) as { type: string }).type;
    this.host.sql.run(
      `UPDATE executions SET completion_kind = ?, completed_at = ?
       WHERE run_id = ? AND step = ? AND attempt = ? AND completed_at IS NULL`,
      COMPLETION_KINDS[type] ?? type,
      this.host.now(),
      key.runId,
      key.step,
      key.attempt,
    );
    for (const session of this.sessions.values()) session.running.delete(id);
    this.touchStep(
      key.runId,
      key.run,
      this.workspaceOf(key.runId, key.step, key.attempt),
      key.step,
    );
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
      if (!this.authorized(bearer)) {
        return { ok: false, response: failure(401, "unauthorized") };
      }
      return {
        ok: true,
        protocol: bearer ? "v1" : null,
        attachment: { kind: "topics", subscriptions: {} },
      };
    }
    return { ok: false, response: failure(404, "not_found") };
  }

  opened(conn: ConnId, attachment: Attachment): void {
    const a = attachment as {
      kind: string;
      token: string | null;
      workspace: string | null;
    };
    if (a.kind !== "worker-pending") return;
    this.op(() => this.resume(conn, a.token, a.workspace));
  }

  private resume(conn: ConnId, token: string | null, workspace: string | null): void {
    const [externalId, secret] = (token ?? "").split(".");
    const id = this.sessionIds.get(externalId ?? "");
    const session = id === undefined ? undefined : this.sessions.get(id);
    if (!session || !secret || sha256(secret) !== session.secretHash) {
      this.close(conn, "session_invalid");
      return;
    }
    const row = this.host.sql.get<{ external_id: string }>(
      "SELECT external_id FROM workspaces WHERE id = ?",
      session.workspaceId,
    );
    if (row?.external_id !== workspace) {
      this.close(conn, "workspace_mismatch");
      return;
    }

    if (session.conn !== null) {
      this.workers.delete(session.conn);
      this.close(session.conn, "replaced");
    }
    this.host.sql.run(
      `UPDATE sessions SET disconnected_at = NULL,
         activated_at = COALESCE(activated_at, ?) WHERE id = ?`,
      this.host.now(),
      session.id,
    );
    session.conn = conn;
    session.expiresAt = null;
    session.draining = false;
    this.workers.set(conn, session.id);
    this.effects.push({
      type: "attach",
      conn,
      attachment: { kind: "worker", session: session.id },
    });
    this.send(conn, [0, session.externalId, [...session.running.keys()]]);
  }

  message(conn: ConnId, text: string): void {
    const sessionId = this.workers.get(conn);
    if (sessionId === undefined) {
      this.op(() => this.topics.message(conn, text));
      return;
    }
    const session = this.sessions.get(sessionId)!;
    const message = JSON.parse(text) as WorkerMessage;
    this.op(() => this.workerMessage(session, message));
  }

  closed(conn: ConnId): void {
    this.op(() => {
      this.topics.closed(conn);
      const id = this.workers.get(conn);
      if (id === undefined) return;
      this.workers.delete(conn);
      for (const waiters of [...this.waiting.values()]) {
        for (const waiter of waiters) if (waiter.conn === conn) this.release(waiter);
      }
      const session = this.sessions.get(id);
      if (!session) return;
      const now = this.host.now();
      session.conn = null;
      session.expiresAt = now + session.reconnectionTimeoutMs;
      this.host.sql.run(
        "UPDATE sessions SET disconnected_at = ? WHERE id = ?",
        now,
        session.id,
      );
    });
  }

  private workerMessage(session: Session, message: WorkerMessage): void {
    const { params } = message;
    const recognised = (id: Json) => session.running.has(id as string);
    switch (message.request) {
      case "declare_targets": {
        const declared = params[0] as Record<string, Record<string, string[]>>;
        session.targets = new Set(
          Object.entries(declared).flatMap(([module, byType]) =>
            Object.values(byType).flatMap((names) =>
              names.map((name) => targetKey(session.workspaceId, module, name)),
            ),
          ),
        );
        session.concurrency = (params[1] as number) ?? 0;
        this.host.sql.run(
          "UPDATE sessions SET targets = ?, concurrency = ? WHERE id = ?",
          JSON.stringify([...session.targets]),
          session.concurrency,
          session.id,
        );
        return;
      }
      case "session_draining":
        session.draining = true;
        return;
      case "started":
        return;
      case "record_heartbeats": {
        const reported = params[0] as Record<string, number>;
        for (const id of Object.keys(reported)) {
          if (session.running.has(id)) session.running.set(id, true);
        }
        for (const [id, seen] of [...session.running]) {
          if (seen && !(id in reported)) this.finish(id, { type: "abandoned" });
        }
        return;
      }
      case "put_result": {
        if (!recognised(params[0]!)) return this.close(session.conn!, "execution_invalid");
        this.recordResult(params[0] as string, {
          type: "value",
          value: formatValue(params[1] as Json[], this.host.sql),
        });
        return;
      }
      case "put_error": {
        if (!recognised(params[0]!)) return this.close(session.conn!, "execution_invalid");
        const [type, errorMessage, frames, retryable] = params[1] as [
          string,
          string,
          [string, number, string, string][],
          boolean | undefined,
        ];
        this.recordResult(params[0] as string, {
          type: "error",
          error: {
            type,
            message: errorMessage,
            frames: frames.map(([file, line, name, code]) => ({ file, line, name, code })),
          },
          retry: null,
          retryable: retryable ?? null,
        });
        return;
      }
      case "put_timeout": {
        if (!recognised(params[0]!)) return this.close(session.conn!, "execution_invalid");
        this.recordResult(params[0] as string, { type: "timeout" });
        return;
      }
      case "submit":
        return this.submit(session, message);
      case "select":
        return this.select(session, message);
      case "notify_terminated": {
        for (const id of params[0] as string[]) {
          if (session.running.has(id)) this.finish(id, { type: "crashed" });
        }
        return;
      }
      default:
        // Not implemented yet: answer anything that's waiting for a reply.
        if (message.id !== undefined) {
          this.send(session.conn!, [3, message.id, "not_implemented"]);
        }
    }
  }

  // Topics

  private route(path: string): TopicSource | null {
    if (path === "workspaces") {
      return {
        root: [],
        full: () => this.workspacesValue(),
        part: (key) => this.workspacesValue()[key],
      };
    }
    const workflow = /^workspaces\/([^/]+)\/workflows\/(.+)\/([^/]+)$/.exec(path);
    if (workflow) {
      const [, workspace, module, target] = workflow as unknown as string[];
      return {
        root: [],
        full: () => this.workflowValue(workspace!, module!, target!),
        part: () => undefined,
      };
    }
    const match = /^workspaces\/([^/]+)\/runs\/([^/]+)$/.exec(path);
    if (!match) return null;
    const [, workspace, run] = match as unknown as [string, string, string];
    return {
      root: ["steps"],
      full: () => this.runValue(workspace, run),
      part: (key) => {
        const row = this.host.sql.get<{ id: number }>(
          "SELECT id FROM runs WHERE external_id = ?",
          run,
        );
        return row && this.stepValue(row.id, run, Number(key.split(":")[1]));
      },
    };
  }

  private workspacesValue(): { [key: string]: Json } {
    const value: { [key: string]: Json } = {};
    const STATES = ["active", "paused", "archived"];
    for (const row of this.host.sql.all<{
      external_id: string;
      name: string;
      base: string | null;
      state: number;
    }>(
      `SELECT w.external_id, w.name, b.external_id AS base, w.state
       FROM workspaces w LEFT JOIN workspaces b ON b.id = w.base_id
       WHERE w.state != 2`,
    )) {
      value[row.external_id] = {
        name: row.name,
        baseId: row.base,
        state: STATES[row.state]!,
      };
    }
    return value;
  }

  private workflowValue(
    workspace: string,
    module: string,
    target: string,
  ): Json | undefined {
    const row = this.host.sql.get<{ targets: string }>(
      `SELECT m.targets FROM manifests m
       JOIN workspaces w ON w.id = m.workspace_id
       WHERE w.external_id = ? AND m.module = ?`,
      workspace,
      module,
    );
    const definition = row && (JSON.parse(row.targets) as Record<string, Json>)[target];
    if (!definition) return undefined;
    const { parameters, instruction, ...configuration } = definition as Record<string, Json>;
    return {
      parameters: parameters ?? [],
      instruction: instruction ?? null,
      configuration,
      runs: {},
    };
  }

  private runValue(workspace: string, run: string): Json | undefined {
    const row = this.host.sql.get<{ id: number; created_at: number }>(
      "SELECT id, created_at FROM runs WHERE external_id = ?",
      run,
    );
    if (!row) return undefined;
    const member = this.host.sql.get(
      `SELECT 1 AS found FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ? AND w.external_id = ? LIMIT 1`,
      row.id,
      workspace,
    );
    if (!member) return undefined;

    const steps: { [key: string]: Json } = {};
    for (const [number, value] of this.stepValues(row.id, run)) {
      steps[`${run}:${number}`] = value;
    }
    return {
      createdAt: row.created_at,
      createdBy: null,
      parent: null,
      requires: {},
      steps,
    };
  }

  private stepValue(runId: number, run: string, number: number): Json | undefined {
    return this.stepValues(runId, run, number).get(number);
  }

  // Every step of a run, or one, loaded in a constant number of queries: a large
  // run can't afford a query per step.
  private stepValues(
    runId: number,
    run: string,
    number?: number,
  ): Map<number, Json> {
    const { sql } = this.host;
    const one = number !== undefined;
    const steps = sql.all<StepColumns & { number: number; created_at: number; type: string }>(
      `SELECT * FROM steps WHERE run_id = ? ${one ? "AND number = ?" : ""} ORDER BY number`,
      ...(one ? [runId, number] : [runId]),
    );

    const children = new Map<string, Json[]>();
    for (const child of sql.all<{
      number: number;
      parent_step: number;
      parent_attempt: number;
    }>(
      `SELECT number, parent_step, parent_attempt FROM steps
       WHERE run_id = ? AND parent_step ${one ? "= ?" : "IS NOT NULL"} ORDER BY number`,
      ...(one ? [runId, number] : [runId]),
    )) {
      const key = `${child.parent_step}:${child.parent_attempt}`;
      if (!children.has(key)) children.set(key, []);
      children.get(key)!.push({
        stepId: `${run}:${child.number}`,
        attempt: 1,
        groupId: null,
      });
    }

    const executions = new Map<number, ExecutionRow[]>();
    for (const row of sql.all<ExecutionRow & { workspace: string }>(
      `SELECT e.*, w.external_id AS workspace FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ? ${one ? "AND e.step = ?" : ""} ORDER BY e.step, e.attempt`,
      ...(one ? [runId, number] : [runId]),
    )) {
      if (!executions.has(row.step)) executions.set(row.step, []);
      executions.get(row.step)!.push(row);
    }

    const values = new Map<number, Json>();
    for (const step of steps) {
      const attempts: Stored = {};
      const details: Stored = {};
      for (const row of (executions.get(step.number) ?? []) as (ExecutionRow & {
        workspace: string;
      })[]) {
        const summary = {
          assignedAt: row.assigned_at,
          completedAt: row.completed_at,
          completion: row.completion_kind
            ? { kind: row.completion_kind, successor: null }
            : null,
          createdAt: row.created_at,
          executeAfter: row.execute_after,
          executionId: `${run}:${step.number}:${row.attempt}`,
          workspaceId: row.workspace,
        };
        attempts[row.attempt] = summary;
        details[row.attempt] = {
          ...summary,
          assets: {},
          checkpoints: { after: {}, before: {} },
          children: children.get(`${step.number}:${row.attempt}`) ?? [],
          createdBy: null,
          dependencies: {},
          groups: {},
          inputs: {},
          metrics: {},
          published: {},
          result: row.result ? (JSON.parse(row.result) as Json) : null,
          resultAt: row.result_at,
        };
      }
      values.set(step.number, {
        arguments: JSON.parse(step.arguments) as Json,
        attempts,
        cacheConfig: null,
        cacheKey: null,
        concurrency: null,
        createdAt: step.created_at,
        executions: details,
        group: null,
        memoKey: null,
        module: step.module,
        parentId:
          step.parent_step === null
            ? null
            : `${run}:${step.parent_step}:${step.parent_attempt}`,
        recurrent: false,
        requires: {},
        retries: null,
        stepNumber: step.number,
        streams: {},
        target: step.target,
        timeoutMs: 0,
        type: step.type,
      });
    }
    return values;
  }

  // HTTP

  private checkVersion(expected: string | undefined): HttpResponse | null {
    if (expected === undefined || expected === this.config.apiVersion) return null;
    return failure(409, "version_mismatch", {
      server: this.config.version,
      expected,
    });
  }

  private authorized(token: string | null): boolean {
    if (!this.config.requireAuth) return true;
    if (!token || !this.config.superTokenHash) return false;
    return sha256(token) === this.config.superTokenHash;
  }

  // For the data plane, which workers reach with their session token rather than
  // a user's. Blobs are served outside the engine, so this is public.
  authorizedForData(token: string | null): boolean {
    if (this.authorized(token)) return true;
    const [externalId, secret] = (token ?? "").split(".");
    const id = this.sessionIds.get(externalId ?? "");
    const session = id === undefined ? undefined : this.sessions.get(id);
    return session !== undefined && !!secret && sha256(secret) === session.secretHash;
  }

  http(request: HttpRequest): HttpResponse {
    const version = this.checkVersion(request.headers["x-api-version"]);
    if (version) return version;
    const bearer = /^Bearer (.+)$/.exec(request.headers["authorization"] ?? "")?.[1] ?? null;
    const data = request.path === "/logs" || request.path === "/metrics";
    if (!(data ? this.authorizedForData(bearer) : this.authorized(bearer))) {
      return failure(401, "unauthorized");
    }

    if (request.path.startsWith("/topics/")) {
      if (request.method !== "GET") return { status: 405 };
      const value = this.topics.capture(request.path.slice("/topics/".length));
      return value === undefined ? failure(404, "not_found") : json(200, value);
    }
    // The data plane isn't built yet. Workers flush to these regardless.
    if (data) return json(200, { ok: true });

    const name = /^\/api\/(\w+)$/.exec(request.path)?.[1];
    if (name === "discover" && request.method === "GET") {
      return json(200, {
        version: this.config.version,
        api_version: this.config.apiVersion,
        access: { workspaces: ["*"] },
      });
    }
    if (request.method !== "POST" || name === undefined) return failure(404, "not_found");
    const body = JSON.parse(request.body || "{}") as Record<string, Json>;
    return this.op(() => {
      switch (name) {
        case "create_workspace":
          return this.createWorkspace(body);
        case "register_manifests":
          return this.registerManifests(body);
        case "create_session":
          return this.createSession(body);
        case "submit_workflow":
          return this.submitWorkflow(body);
        default:
          return failure(404, "not_found");
      }
    });
  }

  private workspaceId(external: Json | undefined): number | undefined {
    return this.host.sql.get<{ id: number }>(
      "SELECT id FROM workspaces WHERE external_id = ?",
      (external as string) ?? "",
    )?.id;
  }

  private createWorkspace(body: Record<string, Json>): HttpResponse {
    const name = body["name"] as string;
    const taken = this.host.sql.get("SELECT 1 AS found FROM workspaces WHERE name = ?", name);
    if (taken) return failure(400, "bad_request", { name: "exists" });
    const baseId = body["baseId"] ? this.workspaceId(body["baseId"]) : null;
    const id = this.generateId("W", "workspaces", 3);
    this.host.sql.run(
      "INSERT INTO workspaces (external_id, name, base_id, created_at) VALUES (?, ?, ?, ?)",
      id,
      name,
      baseId ?? null,
      this.host.now(),
    );
    this.topics.touch("workspaces");
    return json(200, { id });
  }

  private registerManifests(body: Record<string, Json>): HttpResponse {
    const workspaceId = this.workspaceId(body["workspaceId"]);
    if (workspaceId === undefined) return failure(404, "not_found");
    const manifests = body["manifests"] as Record<string, Json>;
    for (const [module, targets] of Object.entries(manifests)) {
      this.host.sql.run(
        `INSERT INTO manifests (workspace_id, module, targets, created_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT (workspace_id, module) DO UPDATE
         SET targets = excluded.targets, created_at = excluded.created_at`,
        workspaceId,
        module,
        JSON.stringify(targets),
        this.host.now(),
      );
    }
    return { status: 204 };
  }

  private createSession(body: Record<string, Json>): HttpResponse {
    const workspaceId = this.workspaceId(body["workspaceId"]);
    if (workspaceId === undefined) return failure(404, "not_found");
    const externalId = this.generateId("", "sessions", SESSION_ID_LENGTH);
    const secret = Array.from(
      this.host.random(SECRET_LENGTH),
      (b) => ID_CHARS[b % ID_CHARS.length],
    ).join("");
    const secretHash = sha256(secret);
    const now = this.host.now();
    const { id } = this.host.sql.get<{ id: number }>(
      `INSERT INTO sessions (external_id, secret_hash, workspace_id, provides, accepts,
         activation_timeout_ms, reconnection_timeout_ms, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`,
      externalId,
      secretHash,
      workspaceId,
      JSON.stringify(body["provides"] ?? {}),
      JSON.stringify(body["accepts"] ?? {}),
      DEFAULT_ACTIVATION_TIMEOUT_MS,
      DEFAULT_RECONNECTION_TIMEOUT_MS,
      now,
    )!;
    this.addSession({
      id,
      externalId,
      secretHash,
      workspaceId,
      targets: new Set(),
      concurrency: 0,
      draining: false,
      conn: null,
      running: new Map(),
      expiresAt: now + DEFAULT_ACTIVATION_TIMEOUT_MS,
      reconnectionTimeoutMs: DEFAULT_RECONNECTION_TIMEOUT_MS,
    });
    return json(200, { sessionId: `${externalId}.${secret}` });
  }

  private submitWorkflow(body: Record<string, Json>): HttpResponse {
    const workspaceId = this.workspaceId(body["workspaceId"]);
    if (workspaceId === undefined) return failure(404, "not_found");
    const module = body["module"] as string;
    const target = body["target"] as string;
    const args = (body["arguments"] as [string, string][]).map(
      ([, value]): Stored => ({
        type: "raw",
        data: JSON.parse(value) as Json,
        references: [],
      }),
    );
    const now = this.host.now();
    const externalId = this.generateId("R", "runs", 3);
    const { id: runId } = this.host.sql.get<{ id: number }>(
      "INSERT INTO runs (external_id, created_at) VALUES (?, ?) RETURNING id",
      externalId,
      now,
    )!;
    const argumentsJson = JSON.stringify(args);
    this.host.sql.run(
      `INSERT INTO steps (run_id, number, module, target, type, arguments, created_at)
       VALUES (?, 1, ?, ?, 'workflow', ?, ?)`,
      runId,
      module,
      target,
      argumentsJson,
      now,
    );
    this.host.sql.run(
      `INSERT INTO executions (run_id, step, attempt, workspace_id, created_at)
       VALUES (?, 1, 1, ?, ?)`,
      runId,
      workspaceId,
      now,
    );
    this.enqueue({
      runId,
      runExternalId: externalId,
      step: 1,
      attempt: 1,
      workspaceId,
      module,
      target,
      arguments: argumentsJson,
      executeAfter: null,
    });
    return json(200, {
      runId: externalId,
      stepId: `${externalId}:1`,
      executionId: `${externalId}:1:1`,
    });
  }
}

interface StepColumns {
  module: string;
  target: string;
  arguments: string;
  parent_step: number | null;
  parent_attempt: number | null;
}

interface WorkerMessage {
  id?: number;
  request: string;
  params: Json[];
}
