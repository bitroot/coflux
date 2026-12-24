// A worker's session: its connection, how it's known to be alive, what it's
// given back when it reconnects, and what it's no longer given once draining.

import assert from "node:assert/strict";
import { test } from "node:test";
import { migrate, migrations } from "@coflux/core";
import { NodeSql } from "../src/sql.ts";
import { handle, setup } from "./harness.ts";
import { commands, sentTo } from "./scenarios.ts";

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
  assert.equal(harness.wakeAt, harness.now + 30_000, "only the liveness check is left");
});

test("what a worker finished while it was away is taken when it reconnects, though memory was lost", () => {
  const { harness, workspace } = setup();
  const sessionId = harness.worker("a", workspace, ["ok"], { concurrency: 0 });
  const first = harness.submit(workspace);
  const second = harness.submit(workspace);
  harness.disconnect("a");
  harness.now += 10_000;
  harness.restart();

  harness.reconnect("b", workspace, sessionId);
  const running = [first.executionId, second.executionId];
  assert.deepEqual(harness.sent.at(-1)!.frame, [0, sessionId.split(".")[0], running]);
  harness.finish("b", first.executionId, 42);
  harness.fail("b", second.executionId, { type: "RuntimeError", message: "something broke" });
  assert.equal(harness.result(workspace, first.runId).value.data, 42);
  const { error } = harness.result(workspace, second.runId);
  assert.deepEqual([error.type, error.message], ["RuntimeError", "something broke"]);
  assert.deepEqual(harness.executes("b"), [], "nothing sent again");
});

test("a worker gone silent with work running is noticed, though its socket isn't closed", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId } = harness.submit(workspace);

  harness.advance(30_000);
  assert.deepEqual(harness.closes, [{ conn: "a", reason: "liveness_timeout" }]);
  assert.equal(harness.run(workspace, runId).result, null, "it may yet reconnect");

  harness.advance(30_000);
  assert.equal(harness.run(workspace, runId).result.type, "abandoned");
});

test("a silent worker is noticed across hibernation, which silence itself causes", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId } = harness.submit(workspace);

  // With no messages arriving, the engine is unloaded, so every timer finds a new
  // engine. Being woken by the timer mustn't read as having heard from the worker.
  harness.advance(120_000, { hibernating: true });
  assert.deepEqual(harness.closes, [{ conn: "a", reason: "liveness_timeout" }]);
  assert.equal(harness.run(workspace, runId).result.type, "abandoned");
});

test("heartbeats keep a worker alive across restarts of the engine", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);

  for (let elapsed = 0; elapsed < 120_000; elapsed += 5_000) {
    harness.advance(5_000);
    harness.message("a", "record_heartbeats", [{ [executionId]: 1 }]);
  }
  harness.restart();
  harness.message("a", "record_heartbeats", [{ [executionId]: 1 }]);
  harness.advance(5_000);
  assert.deepEqual(harness.closes, []);
});

test("heartbeats keep a worker alive without setting the timer for each", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);
  const before = harness.timersSet;

  for (let elapsed = 0; elapsed < 120_000; elapsed += 5_000) {
    harness.advance(5_000);
    harness.message("a", "record_heartbeats", [{ [executionId]: 1 }]);
  }
  assert.deepEqual(harness.closes, []);
  assert.ok(
    harness.timersSet - before <= 5,
    `${harness.timersSet - before} timers over 24 heartbeats`,
  );
});

test("an idle worker can stay silent", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  assert.equal(harness.wakeAt, null);
  harness.advance(3_600_000);
  assert.deepEqual(harness.closes, []);
});

test("a session's count of executions is kept by liveness checks and disconnects", () => {
  const { harness, workspace } = setup();
  const sessionId = harness.worker("a", workspace).split(".")[0]!;
  const count = () => harness.get(`workspaces/${workspace}/sessions`)[sessionId].executions;
  const first = harness.submit(workspace).executionId as string;
  const second = harness.submit(workspace).executionId as string;
  assert.equal(count(), 2);

  // It isn't written per execution, so it's kept as of the last liveness check.
  harness.advance(20_000);
  harness.message("a", "record_heartbeats", [{ [first]: 1, [second]: 1 }]);
  harness.advance(15_000);
  harness.finish("a", first);
  harness.finish("a", second);
  harness.restart();
  assert.equal(count(), 2);

  harness.finish("a", harness.submit(workspace).executionId as string);
  harness.disconnect("a");
  harness.restart();
  assert.equal(count(), 3, "and as of a disconnect");
  assert.equal(harness.get(`workspaces/${workspace}/sessions`)[sessionId].executing, 0);
});

test("a worker that runs one thing at a time doesn't cost a session write per execution", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  harness.finish("a", harness.submit(workspace).executionId as string);
  harness.advance(1_000);
  const writes = () =>
    harness.sql.get<{ seen_at: number }>("SELECT seen_at FROM sessions")!.seen_at;
  const before = writes();
  for (let i = 0; i < 5; i++) {
    harness.advance(1_000);
    harness.finish("a", harness.submit(workspace).executionId as string);
  }
  assert.equal(writes(), before, "seen_at isn't rewritten while it's fresh");
});

test("a cancel made while its worker is away is delivered when it reconnects", () => {
  const { harness, workspace } = setup();
  const sessionId = harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);
  harness.disconnect("a");
  harness.post("cancel_execution", { workspaceId: workspace, executionId });
  harness.reconnect("b", workspace, sessionId);
  assert.deepEqual(
    sentTo(harness, "b", "abort").map((s) => s.frame[1].params),
    [[executionId]],
  );

  // Memory keeps only what's unfinished, so after losing it the worker isn't
  // told it has the execution at all, which it takes as being told to stop.
  harness.disconnect("b");
  harness.restart();
  harness.reconnect("c", workspace, sessionId);
  assert.deepEqual(harness.sent.at(-1)!.frame, [0, sessionId.split(".")[0], []]);
});

test("a finished execution a worker still reports is aborted, though memory was lost", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);
  harness.post("cancel_execution", { workspaceId: workspace, executionId });
  assert.equal(sentTo(harness, "a", "abort").length, 1);

  harness.restart();
  harness.message("a", "record_heartbeats", [{ [executionId]: 2 }]);
  assert.deepEqual(
    sentTo(harness, "a", "abort").map((s) => s.frame[1].params),
    [[executionId], [executionId]],
  );
});

test("a producer's credit and timer pause held back while it was away are sent when it reconnects", () => {
  const { harness, workspace } = setup();
  const sessionId = harness.worker("a", workspace, ["producer"]);
  harness.worker("b", workspace, ["consumer"]);
  const producer = harness.submit(workspace, "producer").executionId as string;
  const consumer = harness.submit(workspace, "consumer").executionId as string;
  harness.call("a", 1, "stream_register", [producer, 0, 0]);
  const stream = harness.reply("a", 1)[2].id as string;
  harness.disconnect("a");
  harness.message("b", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("b", "suspend", [consumer, null, { stream_id: stream, sequence: 0 }]);
  assert.deepEqual(commands(harness, "stream_demand"), []);

  harness.reconnect("c", workspace, sessionId);
  const params = (command: string) => sentTo(harness, "c", command).map((s) => s.frame[1].params);
  assert.deepEqual(params("stream_demand"), [[producer, 0, 1]]);
  assert.deepEqual(params("stream_timer_pause").at(-1), [producer, 0, true]);
});

test("after losing memory, a heartbeat that leaves out an execution abandons it, unless it's only just been sent", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const old = harness.submit(workspace);
  harness.message("a", "record_heartbeats", [{ [old.executionId]: 1 }]);
  harness.now += 15_000;
  const fresh = harness.submit(workspace);
  harness.restart();
  harness.message("a", "record_heartbeats", [{}]);
  assert.equal(harness.run(workspace, old.runId).result.type, "abandoned");
  assert.equal(harness.run(workspace, fresh.runId).result, null, "the worker may not have it yet");
});

test("a draining worker is given nothing more, after losing memory or reconnecting", () => {
  const { harness, workspace } = setup();
  const sessionId = harness.worker("a", workspace);
  harness.message("a", "session_draining", []);
  harness.restart();
  harness.submit(workspace);
  assert.deepEqual(harness.executes("a"), []);
  harness.disconnect("a");
  harness.reconnect("b", workspace, sessionId);
  harness.submit(workspace);
  assert.deepEqual(harness.executes("b"), []);
});

test("an execution whose assignment was lost with the connection is abandoned, and tried again", () => {
  const { harness, workspace } = setup();
  const session = harness.worker("a", workspace, ["ok"], { concurrency: 1 });
  const { executionId } = harness.submit(workspace, "ok", { retries: { limit: 1 } });
  // It may only just have been sent, so it isn't missed yet.
  harness.message("a", "record_heartbeats", [{}]);
  assert.equal(harness.execution(workspace, executionId).result ?? null, null);
  harness.disconnect("a");
  harness.now += 2_000;
  harness.reconnect("b", workspace, session);
  harness.declare("b", ["ok"], { concurrency: 1 });
  // An idle worker sends one on each connection, and no more.
  harness.message("b", "record_heartbeats", [{}]);
  assert.equal(harness.execution(workspace, executionId).result.type, "abandoned");
  harness.advance(60_000);
  assert.equal(harness.executes("b").length, 1);
});

const targetSets = (sql: NodeSql) =>
  sql.get<{ count: number }>("SELECT count(*) AS count FROM target_sets")!.count;

test("sessions that can run the same things share the one list of them, however each said it", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["main", "child"]);
  assert.equal(targetSets(harness.sql), 1);
  harness.worker("b", workspace, ["child", "main"]);
  harness.worker("c", workspace, { test: { workflow: ["main"], task: ["child"] } });
  assert.equal(targetSets(harness.sql), 1);
  // Not one that can run something else, or the same in another workspace.
  harness.worker("d", workspace, ["main"]);
  assert.equal(targetSets(harness.sql), 2);
  const other = harness.post("create_workspace", { name: "other" }).id as string;
  harness.worker("e", other, ["main", "child"]);
  assert.equal(targetSets(harness.sql), 3);

  // Each still has what it said, after losing memory.
  const sessions = () =>
    Object.values(harness.get(`workspaces/${workspace}/sessions`)).map((s: any) => s.targets);
  const before = sessions();
  assert.deepEqual(before, [
    { test: ["child", "main"] },
    { test: ["child", "main"] },
    { test: ["child", "main"] },
    { test: ["main"] },
  ]);
  harness.restart();
  assert.deepEqual(sessions(), before);
  const { executionId } = harness.submit(workspace, "child");
  assert.deepEqual(harness.executes("a"), [executionId]);
});

test("a session that's over is kept without the hash of its secret, however it ended", () => {
  const { harness, workspace } = setup();
  const hashes = () =>
    harness.sql
      .all<{ secret_hash: string; over: number }>(
        "SELECT secret_hash, expired_at IS NOT NULL AS over FROM sessions ORDER BY id",
      )
      .map((row) => [row.secret_hash.length, row.over]);
  // One whose worker went away, and one whose workspace did.
  harness.worker("a", workspace);
  const other = harness.post("create_workspace", { name: "other" }).id as string;
  harness.worker("b", other);
  assert.deepEqual(hashes(), [[64, 0], [64, 0]]);

  harness.disconnect("a");
  harness.now += 30_000;
  harness.engine.wake();
  assert.deepEqual(hashes(), [[0, 1], [64, 0]]);
  harness.post("archive_workspace", { workspaceId: other });
  assert.deepEqual(hashes(), [[0, 1], [0, 1]]);

  // And those that were over before this was so.
  const sql = new NodeSql(":memory:");
  const clearing = migrations.findIndex((migration) => migration.includes("SET secret_hash = ''"));
  migrate(sql, migrations.slice(0, clearing));
  sql.run("INSERT INTO workspaces (id, external_id, name, base_id, created_at) VALUES (1, 'W1', '#W1', NULL, 10)");
  const insert = (id: number, expiredAt: number | null) =>
    sql.run(
      `INSERT INTO sessions (id, external_id, secret_hash, workspace_id, provides, accepts,
         activation_timeout_ms, reconnection_timeout_ms, expired_at, created_at)
       VALUES (?, ?, 'abc', 1, '{}', '{}', 0, 0, ?, 10)`,
      id,
      `s${id}`,
      expiredAt,
    );
  insert(1, 20);
  insert(2, null);
  migrate(sql, migrations);
  assert.deepEqual(
    sql.all<{ secret_hash: string }>("SELECT secret_hash FROM sessions ORDER BY id").map((row) => row.secret_hash),
    ["", "abc"],
  );
});

test("the lists that sessions already had are each kept once, and a session that had none still has none", () => {
  const sql = new NodeSql(":memory:");
  // As it was before lists were kept apart from sessions.
  const at = migrations.findIndex((migration) => migration.includes("CREATE TABLE target_sets"));
  migrate(sql, migrations.slice(0, at));
  sql.run(
    "INSERT INTO workspaces (id, external_id, name, base_id, created_at) VALUES (1, 'W1', '#W1', NULL, 10)",
  );
  const insert = (id: number, targets: string | null) =>
    sql.run(
      `INSERT INTO sessions (id, external_id, secret_hash, workspace_id, provides, accepts, targets,
         activation_timeout_ms, reconnection_timeout_ms, created_at)
       VALUES (?, ?, '', 1, '{}', '{}', ?, 0, 0, 10)`,
      id,
      `s${id}`,
      targets,
    );
  const both = JSON.stringify(["1\0m\0a", "1\0m\0b"]);
  const one = JSON.stringify(["1\0m\0a"]);
  insert(1, both);
  insert(2, one);
  insert(3, both);
  // One that hadn't said, and one that said it could run nothing.
  insert(4, null);
  insert(5, "[]");
  migrate(sql, migrations);

  assert.deepEqual(
    sql
      .all<{ id: number; targets: string | null }>(
        `SELECT s.id, t.targets FROM sessions s LEFT JOIN target_sets t ON t.id = s.target_set_id
         ORDER BY s.id`,
      )
      .map((row) => ({ ...row })),
    [
      { id: 1, targets: both },
      { id: 2, targets: one },
      { id: 3, targets: both },
      { id: 4, targets: null },
      { id: 5, targets: "[]" },
    ],
  );
  assert.equal(targetSets(sql), 3);
  const columns = sql.all<{ name: string }>("PRAGMA table_info(sessions)").map((c) => c.name);
  assert.ok(!columns.includes("targets"));
});

test("a worker that connects again before its last connection is seen to close can wait on the same things afresh", () => {
  const { harness, workspace } = setup();
  const session = harness.worker("a", workspace, { test: { workflow: ["ok"], task: ["x"] } }, { concurrency: 0 });
  const root = harness.submit(workspace).executionId as string;
  const x = harness.child("a", 1, root, "x", []);
  const select = (conn: string, id: number) =>
    harness.call(conn, id, "select", [[handle(x)], root, null, false]);
  select("a", 2);
  harness.reconnect("b", workspace, session);
  // Its requests are numbered from the beginning again.
  select("b", 1);
  select("b", 2);
  const mark = harness.mark();
  harness.finish("b", x, 1);
  const replies = harness.since(mark, "b").filter((frame: any) => frame[0] === 2);
  assert.deepEqual(replies.map((frame: any) => frame[1]).sort(), [1, 2]);
});

test("a worker is told once what it sent has been handled, and what it sends again changes nothing", () => {
  const { harness, workspace } = setup();
  const session = harness.worker("a", workspace, ["ok"]);
  const id = harness.submit(workspace, "ok").executionId as string;
  const stream = harness.registerStream("a", id, 0);
  const send = (conn: string, sequence: number) =>
    harness.message(conn, "stream_append", [id, stream.index, sequence, ["raw", sequence, []]]);
  send("a", 0);
  const mark = harness.mark();
  const asked = harness.call("a", "sync", []);
  assert.deepEqual(harness.since(mark, "a"), [[2, asked, null]]);

  harness.disconnect("a");
  harness.reconnect("b", workspace, session);
  for (const sequence of [0, 1, 2]) send("b", sequence);
  for (let i = 0; i < 2; i++) harness.message("b", "stream_close", [id, stream.index, null]);
  const { items, closure } = harness.get(`streams/${stream.id}`);
  assert.deepEqual(items.map((item: any) => item.sequence), [0, 1, 2]);
  assert.equal(closure.reason, "complete");
});

// A connection lost with a reply on it: the worker asks again on the next, and
// can't know whether it was heard the first time.
test("a request that's sent again with its key makes nothing more", () => {
  const { harness, workspace } = setup();
  const sessionId = harness.worker("a", workspace, ["ok", "child"]);
  const { runId, executionId } = harness.submit(workspace);
  const submit = (key?: number) =>
    ["test", "child", "task", [], executionId, null, null, null, null, null, 0, null, null, null, 0, null, null, key];
  const publish = (value: unknown, key?: number) => [executionId, "models/m", ["raw", value, []], key];

  const child = harness.reply("a", harness.call("a", "submit", submit(1)))[2];
  assert.equal(harness.reply("a", harness.call("a", "catalog_publish", publish("v1", 2)))[2], 1);
  assert.equal(harness.reply("a", harness.call("a", "catalog_publish", publish("v2", 3)))[2], 2);

  harness.disconnect("a");
  harness.restart();
  harness.reconnect("b", workspace, sessionId);
  const ask = (request: string, params: unknown[]) =>
    harness.reply("b", harness.call("b", request, params))[2];
  assert.deepEqual(ask("submit", submit(1)), child);
  assert.equal(ask("catalog_publish", publish("v1", 2)), 1, "though there's one since");
  assert.equal(Object.keys(harness.topic(workspace, runId).steps).length, 2);

  // The same again with another key, or none, is another.
  const others = [submit(4), submit(), submit()].map((params) => ask("submit", params)[0]);
  assert.equal(new Set([child[0], ...others]).size, 4);
  assert.equal(ask("catalog_publish", publish("v1", 5)), 3);
});
