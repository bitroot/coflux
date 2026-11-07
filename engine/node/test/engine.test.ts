// The engine driven directly, on a fake clock. Nothing here sleeps: everything
// time-based happens because the test moved the time.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Connection, type Effect, Engine, sha256 } from "@coflux/core";
import { NodeSql } from "../src/sql.ts";

const CONFIG = {
  version: "0.0.0",
  apiVersion: "0.0",
  requireAuth: false,
  superTokenHash: null,
};

class Harness {
  readonly sql = new NodeSql(":memory:");
  readonly sockets = new Map<string, unknown>();
  readonly sent: { conn: string; frame: any }[] = [];
  now = 1_000_000;
  wakeAt: number | null = null;
  engine: Engine;

  constructor(private readonly requireAuth = false) {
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
      this.requireAuth
        ? { ...CONFIG, requireAuth: true, superTokenHash: sha256("super-token") }
        : CONFIG,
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
      }
    }
  }

  post(name: string, body: unknown): any {
    const reply = this.engine.http({
      method: "POST",
      path: `/api/${name}`,
      query: {},
      headers: {},
      body: JSON.stringify(body),
    });
    return reply.body ? JSON.parse(reply.body) : null;
  }

  run(workspace: string, id: string): any {
    const reply = this.engine.http({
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

  message(conn: string, request: string, params: unknown[]): void {
    this.engine.message(conn, JSON.stringify({ request, params }));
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

function setup() {
  const harness = new Harness();
  const { id } = harness.post("create_workspace", { name: "default" });
  return { harness, workspace: id as string };
}

test("an execution goes to a worker that declared its target, and no other", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["other"]);
  harness.worker("b", workspace, ["ok"]);
  const { executionId } = harness.submit(workspace);
  assert.deepEqual(harness.executes("a"), []);
  assert.deepEqual(harness.executes("b"), [executionId]);
});

test("work waits for a worker, then starts when one declares it", () => {
  const { harness, workspace } = setup();
  const { executionId } = harness.submit(workspace);
  assert.equal(harness.engine.quiescent(), true);
  harness.worker("a", workspace);
  assert.deepEqual(harness.executes("a"), [executionId]);
  assert.equal(harness.engine.quiescent(), false);
});

test("a worker's concurrency is respected, and freed by termination", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const runs = [harness.submit(workspace), harness.submit(workspace), harness.submit(workspace)];
  assert.equal(harness.executes("a").length, 2);
  harness.message("a", "put_result", [runs[0].executionId, ["raw", 1, []]]);
  assert.equal(harness.executes("a").length, 2, "a result alone doesn't free the slot");
  harness.message("a", "notify_terminated", [[runs[0].executionId]]);
  assert.equal(harness.executes("a").length, 3);
});

test("a disconnected session is given its reconnection timeout, then abandoned", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace);
  assert.deepEqual(harness.executes("a"), [executionId]);

  harness.disconnect("a");
  assert.equal(harness.wakeAt, harness.now + 30_000);
  harness.now += 29_999;
  harness.engine.wake();
  assert.equal(harness.run(workspace, runId).result, null);

  harness.now += 1;
  harness.engine.wake();
  const execution = harness.run(workspace, runId);
  assert.equal(execution.result.type, "abandoned");
  assert.equal(execution.completion.kind, "abandoned");
});

test("the reconnection deadline survives losing memory", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId } = harness.submit(workspace);
  harness.disconnect("a");
  const deadline = harness.wakeAt!;

  harness.now += 10_000;
  harness.restart();
  assert.equal(harness.wakeAt, deadline, "measured from the disconnect, not the restart");
  harness.now = deadline;
  harness.engine.wake();
  assert.equal(harness.run(workspace, runId).result.type, "abandoned");
});

test("losing memory loses nothing: sockets, targets, running work and the queue", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const running = harness.submit(workspace);
  harness.submit(workspace);
  const queued = harness.submit(workspace);
  assert.equal(harness.executes("a").length, 2);

  harness.restart();

  // No redeclaring, no reconnecting: the socket is still there.
  harness.message("a", "put_result", [running.executionId, ["raw", 1, []]]);
  harness.message("a", "notify_terminated", [[running.executionId]]);
  assert.deepEqual(harness.executes("a").at(-1), queued.executionId);
});

test("a worker reconnecting to its session gets its executions back", () => {
  const { harness, workspace } = setup();
  const sessionId = harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);
  harness.disconnect("a");

  const token = Buffer.from(sessionId).toString("base64url");
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/worker",
    query: { workspaceId: workspace },
    headers: { "sec-websocket-protocol": `session.${token}, v1` },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set("b", upgrade.attachment);
  harness.engine.opened("b", upgrade.attachment);
  const hello = harness.sent.at(-1)!;
  assert.equal(hello.conn, "b");
  assert.deepEqual(hello.frame[2], [executionId]);
  assert.equal(harness.wakeAt, null);
});

test("the data plane takes a live session's token, and nothing else", () => {
  const harness = new Harness(true);
  const token = "super-token";
  const headers = { authorization: `Bearer ${token}` };
  const created = harness.engine.http({
    method: "POST",
    path: "/api/create_workspace",
    query: {},
    headers,
    body: JSON.stringify({ name: "default" }),
  });
  const workspaceId = JSON.parse(created.body!).id;
  const session = harness.engine.http({
    method: "POST",
    path: "/api/create_session",
    query: {},
    headers,
    body: JSON.stringify({ workspaceId }),
  });
  const { sessionId } = JSON.parse(session.body!);

  assert.equal(harness.engine.authorizedForData(null), false);
  assert.equal(harness.engine.authorizedForData("wrong"), false);
  assert.equal(harness.engine.authorizedForData(`${sessionId}x`), false);
  assert.equal(harness.engine.authorizedForData(token), true);
  assert.equal(harness.engine.authorizedForData(sessionId), true);
  const api = harness.engine.http({
    method: "GET",
    path: "/topics/workspaces",
    query: {},
    headers: { authorization: `Bearer ${sessionId}` },
    body: "",
  });
  assert.equal(api.status, 401, "a session token doesn't open the API");
});

test("a failed operation sends nothing and leaves nothing behind", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const before = harness.sent.length;
  assert.throws(() =>
    harness.post("submit_workflow", {
      workspaceId: workspace,
      module: "test",
      target: "ok",
      arguments: [["json", "not json"]],
    }),
  );
  assert.equal(harness.sent.length, before);
  const { count } = harness.sql.get<{ count: number }>("SELECT count(*) AS count FROM runs")!;
  assert.equal(count, 0);
});
