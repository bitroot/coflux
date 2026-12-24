// The engine on a fake clock, with sockets, a timer and stores it can drive
// directly. Shared by the test files that exercise the engine.

import assert from "node:assert/strict";
import {
  type CheckResult,
  type Connection,
  type Effect,
  Engine,
  type EngineConfig,
  type HttpRequest,
  type Need,
  sha256,
} from "@coflux/core";
import { NodeSql } from "../src/sql.ts";

export const CONFIG = {
  version: "0.0.0",
  apiVersion: "0.0",
  requireAuth: false,
  superTokenHash: null,
};

// A value as a worker sends it, with nothing it references.
export const raw = (value: unknown) => ["raw", value, []];

// An argument as the API takes it.
export const json = (value: unknown) => ["json", JSON.stringify(value)];

// What a worker selects on, or cancels.
export const handle = (id: string) => ({ type: "execution", id });
export const inputHandle = (id: string) => ({ type: "input", id });
export const streamHandle = (id: string, sequence = 0) => ({ type: "stream", id, sequence });
export const catalogHandle = (path: string, number?: number) =>
  number === undefined ? { type: "catalog", path } : { type: "catalog", path, number };

// Another attempt at an execution's step.
export const attemptOf = (id: string, attempt: number) =>
  `${id.slice(0, id.lastIndexOf(":"))}:${attempt}`;

// Random bytes from a seed, the same every time: for ids that a test compares
// as part of a whole value.
export function seeded(seed = 1): (bytes: number) => Uint8Array {
  let state = seed >>> 0;
  return (bytes) =>
    new Uint8Array(bytes).map(() => {
      state = (state + 0x6d2b79f5) >>> 0;
      let t = Math.imul(state ^ (state >>> 15), state | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return (t ^ (t >>> 14)) >>> 0;
    });
}

// Targets as a worker declares them: names, as workflows of one module, or
// names by type by module.
export type Targets = string[] | Record<string, Record<string, string[]>>;

export interface WorkerOptions {
  // The module that a list of names is in.
  module?: string;
  // How many executions it takes at once, where 0 is no limit.
  concurrency?: number;
  provides?: Record<string, unknown>;
  accepts?: Record<string, unknown>;
}

// What `submit_workflow` takes beside the workspace and target. Arguments are
// as the API takes them: see `json`.
export interface SubmitOptions {
  module?: string;
  arguments?: unknown[];
  waitFor?: number[];
  cache?: object;
  defer?: object;
  memo?: boolean | number[];
  delayMs?: number;
  retries?: object;
  recurrent?: boolean;
  requires?: object;
  timeoutMs?: number;
  streams?: object;
  concurrency?: object;
  idempotencyKey?: string;
  catalog?: string;
  headers?: Record<string, string>;
}

// What a worker's `submit` takes, beside the target and arguments.
export interface ChildOptions {
  module?: string;
  type?: string;
  group?: number;
  waitFor?: number[];
  cache?: object;
  defer?: object;
  memo?: boolean | number[];
  delayMs?: number;
  retries?: object;
  recurrent?: boolean;
  requires?: object;
  timeoutMs?: number;
  streams?: object;
  concurrency?: object;
}

export interface InputOptions {
  template?: string;
  placeholders?: Record<string, unknown>;
  schema?: object;
  key?: string;
  title?: string;
  actions?: unknown;
  initial?: unknown;
  requires?: object;
}

// An execute command, by what each of its params is.
export interface Execute {
  id: string;
  module: string;
  target: string;
  arguments: any[];
  runId: string;
  workspaceId: string;
  timeoutMs: number;
  streams: any;
  checkpoints: Record<string, any>;
}

// How a worker's request was answered: with a value, or refused.
export type Answer = { value: any } | { error: string; details?: any };

export class Harness {
  readonly sockets = new Map<string, unknown>();
  readonly sent: { conn: string; frame: any }[] = [];
  readonly closes: { conn: string; reason: string }[] = [];
  // Service tokens the host has been told were revoked, by external id.
  readonly revokes: string[] = [];
  timersSet = 0;
  now = 1_000_000;
  wakeAt: number | null = null;
  engine: Engine;
  // Cold storage, in memory, with puts and gets left outstanding until the
  // test settles them.
  readonly store = new Map<string, string>();
  puts: { key: string; body: string }[] = [];
  gets: string[] = [];
  // Launches, polls and stops, left for the test to answer.
  launcherCalls: Extract<Effect, { type: "launch" | "poll" | "stop" }>[] = [];
  // Pool checks asked for, and how they're answered, as a host would before
  // making the request; null to leave one unanswered.
  checks: Extract<Need, { type: "check" }>[] = [];
  checker: (need: Extract<Need, { type: "check" }>) => CheckResult | null = () => ({ ok: true });
  // Where ids come from. Replaced with `seeded()` for ids that are the same
  // every run.
  random: (bytes: number) => Uint8Array = (bytes) =>
    new Uint8Array(bytes).map(() => Math.floor(Math.random() * 256));
  // Ids for requests that don't give their own, well clear of those that do.
  private requests = 100_000;

  // On a database of its own, unless it's given one to start on.
  constructor(
    private readonly requireAuth = false,
    private readonly extra: Partial<EngineConfig> = {},
    readonly sql = new NodeSql(":memory:"),
  ) {
    this.engine = this.start();
  }

  start(): Engine {
    return new Engine(
      {
        sql: this.sql,
        now: () => this.now,
        random: (bytes) => this.random(bytes),
        connections: (): Connection[] =>
          [...this.sockets].map(([id, attachment]) => ({ id, attachment })),
        dispatch: (effects) => this.dispatch(effects),
      },
      {
        ...(this.requireAuth
          ? { ...CONFIG, requireAuth: true, superTokenHash: sha256("super-token") }
          : CONFIG),
        ...this.extra,
      },
    );
  }

  // What losing memory does: same database and sockets, new engine.
  restart(): void {
    this.engine = this.start();
  }

  private dispatch(effects: Effect[]): void {
    for (const effect of effects) {
      if (effect.type === "send") {
        this.sent.push({ conn: effect.conn, frame: JSON.parse(effect.frame) });
      } else if (effect.type === "attach") {
        this.sockets.set(effect.conn, effect.attachment);
      } else if (effect.type === "wakeAt") {
        this.wakeAt = effect.at;
        this.timersSet++;
      } else if (effect.type === "close") {
        this.closes.push({ conn: effect.conn, reason: effect.reason });
        this.sockets.delete(effect.conn);
      } else if (effect.type === "coldPut") {
        this.puts.push({ key: effect.key, body: effect.body });
      } else if (effect.type === "coldGet") {
        this.gets.push(effect.key);
      } else if (effect.type === "revoke") {
        this.revokes.push(effect.token);
      } else {
        this.launcherCalls.push(effect);
      }
    }
  }

  // Completes every outstanding put and get, and any they lead to.
  settle(): void {
    while (this.puts.length > 0 || this.gets.length > 0) {
      const put = this.puts.shift();
      if (put) {
        this.store.set(put.key, put.body);
        this.engine.coldStored(put.key, true);
      }
      const get = this.gets.shift();
      if (get !== undefined) this.engine.coldLoaded(get, this.store.get(get) ?? null);
    }
  }

  // A request as a host makes it: anything it needs from cold storage, or a
  // pool check, first.
  http(request: HttpRequest) {
    for (const need of this.engine.prefetch(request)) {
      if (need.type === "cold") this.engine.coldLoaded(need.key, this.store.get(need.key) ?? null);
      if (need.type === "check") {
        this.checks.push(need);
        const result = this.checker(need);
        if (result) this.engine.checked(need.key, result);
      }
    }
    return this.engine.http(request);
  }

  // An API operation's status, and its body as it was parsed.
  request(
    name: string,
    body: unknown,
    headers: Record<string, string> = {},
  ): { status: number; body: any } {
    const reply = this.http({
      method: "POST",
      path: `/api/${name}`,
      query: {},
      headers,
      body: JSON.stringify(body),
    });
    return { status: reply.status, body: reply.body ? JSON.parse(reply.body) : null };
  }

  post(name: string, body: unknown, headers: Record<string, string> = {}): any {
    return this.request(name, body, headers).body;
  }

  // What tests use to put everything settled in cold storage.
  rotate(): void {
    this.post("rotate_epoch", {}, { authorization: "Bearer super-token" });
  }

  run(workspace: string, id: string): any {
    const reply = this.http({
      method: "GET",
      path: `/topics/workspaces/${workspace}/runs/${id}`,
      query: {},
      headers: {},
      body: "",
    });
    const value = JSON.parse(reply.body!);
    return value.steps[`${id}:1`].executions["1"];
  }

  // A run's result as a client asks for it: the latest attempt at its first
  // step, whatever came before. Null until that attempt has one.
  result(workspace: string, id: string): any {
    const { executions } = this.topic(workspace, id).steps[`${id}:1`];
    const latest = Math.max(...Object.keys(executions).map(Number));
    return executions[latest].result;
  }

  worker(conn: string, workspace: string, targets: Targets = ["ok"], o: WorkerOptions = {}): string {
    const { sessionId } = this.post("create_session", {
      workspaceId: workspace,
      provides: o.provides,
      accepts: o.accepts,
    });
    this.reconnect(conn, workspace, sessionId);
    this.declare(conn, targets, o);
    return sessionId;
  }

  // Says what a connected worker can run, as it does when it starts.
  declare(conn: string, targets: Targets, o: WorkerOptions = {}): void {
    const declared = Array.isArray(targets) ? { [o.module ?? "test"]: { workflow: targets } } : targets;
    this.message(conn, "declare_targets", [declared, o.concurrency ?? 2]);
  }

  // A worker connecting again to the session it had, on a new socket.
  reconnect(conn: string, workspace: string, sessionId: string): void {
    const token = Buffer.from(sessionId).toString("base64url");
    const upgrade = this.engine.upgrade({
      method: "GET",
      path: "/worker",
      query: { workspaceId: workspace },
      headers: { "sec-websocket-protocol": `session.${token}, v1` },
      body: "",
    });
    assert.ok(upgrade.ok);
    this.sockets.set(conn, upgrade.attachment);
    this.engine.opened(conn, upgrade.attachment);
  }

  message(conn: string, request: string, params: unknown[]): void {
    this.engine.message(conn, JSON.stringify({ request, params }));
  }

  // A request that expects a reply, for the frame to be looked for afterwards.
  // Without an id, it's given one, and the id is returned.
  call(conn: string, request: string, params: unknown[]): number;
  call(conn: string, id: number, request: string, params: unknown[]): number;
  call(conn: string, ...rest: unknown[]): number {
    const [id, request, params] = (typeof rest[0] === "number" ? rest : [this.requests++, ...rest]) as [
      number,
      string,
      unknown[],
    ];
    this.engine.message(conn, JSON.stringify({ id, request, params }));
    return id;
  }

  reply(conn: string, id: number): any {
    return this.sent.find((s) => s.conn === conn && s.frame[0] === 2 && s.frame[1] === id)?.frame;
  }

  // A request's reply or refusal, or nothing while it's unanswered.
  answer(conn: string, id: number): Answer | undefined {
    const found = this.sent.find(
      (s) => s.conn === conn && (s.frame[0] === 2 || s.frame[0] === 3) && s.frame[1] === id,
    );
    if (!found) return undefined;
    const [kind, , value, details] = found.frame;
    if (kind === 2) return { value };
    return details === undefined ? { error: value } : { error: value, details };
  }

  // A parent execution with one child. The worker can run both at once.
  family(workspace: string, retries: unknown = null) {
    this.worker("a", workspace, ["ok", "child"]);
    const parent = this.submit(workspace).executionId as string;
    this.call("a", 1, "submit", [
      "test", "child", "task", [], parent, null, null, null, null, null, 0, retries,
    ]);
    const child = this.reply("a", 1)[2][0] as string;
    return { parent, child };
  }

  // Submits a child, in the order the protocol lays out its options, with the
  // request's id given or not.
  child(conn: string, parent: string, target: string, args?: unknown[], o?: ChildOptions): string;
  child(conn: string, id: number, parent: string, target: string, args: unknown[], o?: ChildOptions): string;
  child(conn: string, ...rest: unknown[]): string {
    const [id, parent, target, args = [], o = {}] = (
      typeof rest[0] === "number" ? rest : [this.requests++, ...rest]
    ) as [number, string, string, unknown[] | undefined, ChildOptions | undefined];
    this.call(conn, id, "submit", [
      o.module ?? "test", target, o.type ?? "task", args, parent, o.group ?? null,
      o.waitFor ?? null, o.cache ?? null, o.defer ?? null, o.memo ?? null, o.delayMs ?? 0,
      o.retries ?? null, o.recurrent ?? null, o.requires ?? null, o.timeoutMs ?? 0,
      o.streams ?? null, o.concurrency ?? null,
    ]);
    return this.reply(conn, id)[2][0] as string;
  }

  // Finishes an execution as a worker would.
  finish(conn: string, id: string, value: unknown = 1): void {
    this.message(conn, "put_result", [id, ["raw", value, []]]);
    this.message(conn, "notify_terminated", [[id]]);
  }

  // Fails an execution as a worker would. Frames are [file, line, name, code].
  fail(
    conn: string,
    id: string,
    o: { type?: string; message?: string; frames?: unknown[][]; retryable?: boolean } = {},
  ): void {
    const error: unknown[] = [o.type ?? "Error", o.message ?? "failed", o.frames ?? []];
    if (o.retryable !== undefined) error.push(o.retryable);
    this.message(conn, "put_error", [id, error]);
    this.message(conn, "notify_terminated", [[id]]);
  }

  // Ends an execution as a worker does when it runs out of time.
  timeout(conn: string, id: string): void {
    this.message(conn, "put_timeout", [id]);
    this.message(conn, "notify_terminated", [[id]]);
  }

  // Suspends an execution as a worker would: to be resumed at once, after a
  // time, or once a stream reaches a sequence or a catalog path has a newer
  // version. Gives the attempt that will resume it.
  suspend(
    conn: string,
    id: string,
    o: { executeAfter?: number; stream?: { id: string; sequence: number }; path?: string } = {},
  ): string {
    const wait = o.stream
      ? { stream_id: o.stream.id, sequence: o.stream.sequence }
      : o.path === undefined
        ? null
        : { path: o.path };
    this.message(conn, "suspend", wait ? [id, o.executeAfter ?? null, wait] : [id, o.executeAfter ?? null]);
    this.message(conn, "notify_terminated", [[id]]);
    const [run, step, attempt] = id.split(":");
    const row = this.sql.get<{ successor: number | null }>(
      `SELECT e.successor FROM executions e JOIN runs r ON r.id = e.run_id
       WHERE r.external_id = ? AND e.step = ? AND e.attempt = ?`,
      run!,
      Number(step),
      Number(attempt),
    );
    assert.ok(row?.successor, `${id} has no successor`);
    return attemptOf(id, row.successor);
  }

  // Cancels an execution, and what it led to, through the API.
  cancel(workspace: string, executionId: string): { status: number; body: any } {
    return this.request("cancel_execution", { workspaceId: workspace, executionId });
  }

  // Waits on handles from an execution, giving the request's id: answered at
  // once if any is ready, or once one is, or at the timeout. Suspending gives
  // up the execution's slot, for an attempt that resumes once one is ready.
  select(
    conn: string,
    from: string,
    handles: object[],
    o: { timeoutMs?: number | null; suspend?: boolean } = {},
  ): number {
    return this.call(conn, "select", [handles, from, o.timeoutMs ?? null, o.suspend ?? false]);
  }

  // Asks a question from an execution, giving the input's id.
  input(conn: string, from: string, o: InputOptions = {}): string {
    const id = this.call(conn, "submit_input", [
      from, o.template ?? "Name?", o.placeholders ?? {},
      o.schema === undefined ? null : JSON.stringify(o.schema), o.key ?? null, o.title ?? null,
      o.actions ?? null, o.initial ?? null, o.requires ?? null,
    ]);
    const answer = this.answer(conn, id);
    assert.ok(answer && "value" in answer, JSON.stringify(answer));
    return answer.value as string;
  }

  // Registers an execution's stream at a position, giving where it's numbered
  // from.
  registerStream(
    conn: string,
    execution: string,
    position: number,
    o: { buffer?: number | null; timeoutMs?: number | null } = {},
  ): { id: string; index: number; head: number } {
    const id = this.call(conn, "stream_register", [
      execution, position, o.buffer ?? null, o.timeoutMs ?? null,
    ]);
    return this.reply(conn, id)[2];
  }

  catalogPublish(conn: string, execution: string, path: string, value: unknown[]): Answer | undefined {
    return this.answer(conn, this.call(conn, "catalog_publish", [execution, path, value]));
  }

  catalogGet(conn: string, execution: string, path: string, number?: number): Answer | undefined {
    return this.answer(conn, this.call(conn, "catalog_get", [execution, path, number ?? null]));
  }

  // The whole of a run's topic, as a workspace sees it.
  topic(workspace: string, id: string): any {
    const reply = this.http({
      method: "GET",
      path: `/topics/workspaces/${workspace}/runs/${id}`,
      query: {},
      headers: {},
      body: "",
    });
    return JSON.parse(reply.body!);
  }

  // An execution as it's shown: in the run's topic if it's in the latest tree,
  // and otherwise in the topic that opens it.
  execution(workspace: string, id: string): any {
    const [run, step, attempt] = id.split(":");
    const opened = this.get(`workspaces/${workspace}/runs/${run}/executions/${id}`);
    const steps = opened.root ? opened.steps : this.topic(workspace, run!).steps;
    return steps[`${run}:${step}`].executions[attempt!];
  }

  // Subscribes to a topic, giving what a client would hold after applying
  // everything it's been sent since.
  subscribe(conn: string, channel: number, path: string): () => any {
    if (!this.sockets.has(conn)) {
      const upgrade = this.engine.upgrade({
        method: "GET",
        path: "/topics",
        query: {},
        headers: {},
        body: "",
      });
      assert.ok(upgrade.ok);
      this.sockets.set(conn, upgrade.attachment);
      this.engine.opened(conn, upgrade.attachment);
    }
    this.engine.message(conn, JSON.stringify([2, channel, path]));
    return () => {
      let value: any;
      for (const sent of this.sent) {
        const { frame } = sent;
        if (sent.conn !== conn || frame[1] !== channel) continue;
        if (frame[0] === 2) value = structuredClone(frame[2]);
        if (frame[0] !== 3) continue;
        for (const [op, path, arg] of frame[2]) {
          const keys = op === 0 ? path.slice(0, -1) : path;
          let node = value;
          for (const key of keys) node = node[key];
          if (op === 0) node[path[path.length - 1]] = structuredClone(arg);
          else delete node[arg];
        }
      }
      return value;
    };
  }

  get(path: string): any {
    const reply = this.http({
      method: "GET",
      path: `/topics/${path}`,
      query: {},
      headers: {},
      body: "",
    });
    return reply.body ? JSON.parse(reply.body) : undefined;
  }

  // Advances to each deadline in turn, as the timer would. While the clock
  // stands still, whatever's queued ties on when it was queued, and goes by
  // run, step and attempt instead: a test of what waits its turn moves the
  // clock between the things it queues.
  advance(ms: number, { hibernating = false } = {}): void {
    const end = this.now + ms;
    while (this.wakeAt !== null && this.wakeAt <= end) {
      this.now = this.wakeAt;
      // Firing spends the timer.
      this.wakeAt = null;
      if (hibernating) this.restart();
      this.engine.wake();
    }
    this.now = end;
  }

  disconnect(conn: string): void {
    this.sockets.delete(conn);
    this.engine.closed(conn);
  }

  executes(conn: string): string[] {
    return this.sent
      .filter((s) => s.conn === conn && s.frame[0] === 1 && s.frame[1].command === "execute")
      .map((s) => s.frame[1].params[0]);
  }

  // The commands of one kind sent to a connection: their params, in order.
  commands(conn: string, command: string): any[][] {
    return this.sent
      .filter((s) => s.conn === conn && s.frame[0] === 1 && s.frame[1].command === command)
      .map((s) => s.frame[1].params);
  }

  // The last time an execution was sent to a connection.
  executed(conn: string, id: string): Execute | undefined {
    const params = this.commands(conn, "execute").findLast(([sent]) => sent === id);
    if (!params) return undefined;
    const [, module, target, args, runId, workspaceId, timeoutMs, streams, checkpoints] = params;
    return { id, module, target, arguments: args, runId, workspaceId, timeoutMs, streams, checkpoints };
  }

  // The executions a connection has been told to stop.
  aborts(conn: string): string[] {
    return this.commands(conn, "abort").map(([id]) => id);
  }

  // What a consumer's subscription has been sent: each item's sequence and
  // value, and the reason and error it was closed with.
  delivered(consumer: string, subscription: number) {
    const mine = (command: string) =>
      this.sent
        .filter((s) => s.frame[0] === 1 && s.frame[1].command === command)
        .map((s) => s.frame[1].params)
        .filter(([to, id]) => to === consumer && id === subscription);
    return {
      items: mine("stream_items").flatMap(([, , items]) => items) as [number, unknown][],
      closed: mine("stream_closed").map(([, , reason, error]) => [reason, error]) as [string, unknown][],
    };
  }

  // The credit a producer's been given, and its idle timer paused and resumed,
  // by stream index.
  demands(producer: string): [number, number][] {
    return this.producerCommands(producer, "stream_demand") as [number, number][];
  }

  pauses(producer: string): [number, boolean][] {
    return this.producerCommands(producer, "stream_timer_pause") as [number, boolean][];
  }

  private producerCommands(producer: string, command: string): unknown[][] {
    return this.sent
      .filter((s) => s.frame[0] === 1 && s.frame[1].command === command)
      .map((s) => s.frame[1].params)
      .filter(([to]) => to === producer)
      .map(([, ...rest]) => rest);
  }

  // A point in what's been sent, to look at what's been sent since.
  mark(): number {
    return this.sent.length;
  }

  // The frames sent since a mark, to one connection or to any.
  since(mark: number, conn?: string): any[] {
    return this.sent
      .slice(mark)
      .filter((s) => conn === undefined || s.conn === conn)
      .map((s) => s.frame);
  }

  submit(workspace: string, target = "ok", o: SubmitOptions = {}) {
    const { module = "test", arguments: args = [], headers = {}, ...options } = o;
    return this.post(
      "submit_workflow",
      { workspaceId: workspace, module, target, arguments: args, ...options },
      headers,
    );
  }
}

// An engine with a workspace, given any configuration beside the defaults,
// and ids from a seed if it's given one.
export function setup(config: Partial<EngineConfig> = {}, { seed }: { seed?: number } = {}) {
  const harness = new Harness(false, config);
  if (seed !== undefined) harness.random = seeded(seed);
  const { id } = harness.post("create_workspace", { name: "default" });
  return { harness, workspace: id as string };
}
