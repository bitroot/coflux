// The engine on a fake clock, with sockets, a timer and stores it can drive
// directly. Shared by the test files that exercise the engine.

import assert from "node:assert/strict";
import {
  type Connection,
  type Effect,
  Engine,
  type EngineConfig,
  type HttpRequest,
  sha256,
} from "@coflux/core";
import { NodeSql } from "../src/sql.ts";

export const CONFIG = {
  version: "0.0.0",
  apiVersion: "0.0",
  requireAuth: false,
  superTokenHash: null,
};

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
        random: (n) => new Uint8Array(n).map(() => Math.floor(Math.random() * 256)),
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

  // A request as a host makes it: anything it needs from cold storage first.
  http(request: HttpRequest) {
    for (const need of this.engine.prefetch(request)) {
      if (need.type === "cold") this.engine.coldLoaded(need.key, this.store.get(need.key) ?? null);
    }
    return this.engine.http(request);
  }

  post(name: string, body: unknown, headers: Record<string, string> = {}): any {
    const reply = this.http({
      method: "POST",
      path: `/api/${name}`,
      query: {},
      headers,
      body: JSON.stringify(body),
    });
    return reply.body ? JSON.parse(reply.body) : null;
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

  worker(conn: string, workspace: string, targets = ["ok"]): string {
    const { sessionId } = this.post("create_session", { workspaceId: workspace });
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
    this.message(conn, "declare_targets", [{ test: { workflow: targets } }, 2]);
    return sessionId;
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
  call(conn: string, id: number, request: string, params: unknown[]): void {
    this.engine.message(conn, JSON.stringify({ id, request, params }));
  }

  reply(conn: string, id: number): any {
    return this.sent.find((s) => s.conn === conn && s.frame[0] === 2 && s.frame[1] === id)?.frame;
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

  // Submits a child, in the order the protocol lays out its options.
  child(conn: string, id: number, parent: string, target: string, args: unknown[], o: any = {}) {
    this.call(conn, id, "submit", [
      "test", target, o.type ?? "task", args, parent, o.group ?? null, o.waitFor ?? null,
      o.cache ?? null, o.defer ?? null, o.memo ?? null, o.delayMs ?? 0, null,
      o.recurrent ?? null, o.requires ?? null, 0, null, o.concurrency ?? null,
    ]);
    return this.reply(conn, id)[2][0] as string;
  }

  // Finishes an execution as a worker would.
  finish(conn: string, id: string, value: unknown = 1): void {
    this.message(conn, "put_result", [id, ["raw", value, []]]);
    this.message(conn, "notify_terminated", [[id]]);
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

  // Advances to each deadline in turn, as the timer would.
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

  submit(workspace: string, target = "ok") {
    return this.post("submit_workflow", {
      workspaceId: workspace,
      module: "test",
      target,
      arguments: [],
    });
  }
}

export function setup() {
  const harness = new Harness();
  const { id } = harness.post("create_workspace", { name: "default" });
  return { harness, workspace: id as string };
}
