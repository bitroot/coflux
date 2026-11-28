// The engine driven directly, on a fake clock. Nothing here sleeps: everything
// time-based happens because the test moved the time.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type EngineConfig, sha256 } from "@coflux/core";
import { Harness, setup } from "./harness.ts";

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
  assert.equal(harness.wakeAt, harness.now + 30_000, "only the liveness check is left");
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
    method: "POST",
    path: "/api/create_workspace",
    query: {},
    headers: { authorization: `Bearer ${sessionId}` },
    body: JSON.stringify({ name: "other" }),
  });
  assert.equal(api.status, 401, "a session token doesn't open the API");
  // A launched worker looks its workspace up with the token it was given.
  const topic = harness.engine.http({
    method: "GET",
    path: "/topics/workspaces",
    query: {},
    headers: { authorization: `Bearer ${sessionId}` },
    body: "",
  });
  assert.equal(topic.status, 200);
  assert.deepEqual(Object.keys(JSON.parse(topic.body!)), [workspaceId]);
});

test("a failed operation sends nothing and leaves nothing behind", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const before = harness.sent.length;
  // Failing part way through, once the run is written.
  harness.sql.run(
    "CREATE TRIGGER fail BEFORE INSERT ON steps BEGIN SELECT RAISE(ABORT, 'failed'); END",
  );
  assert.throws(() => harness.submit(workspace));
  harness.sql.run("DROP TRIGGER fail");
  assert.equal(harness.sent.length, before);
  const { count } = harness.sql.get<{ count: number }>("SELECT count(*) AS count FROM runs")!;
  assert.equal(count, 0);
});

const handle = (id: string) => ({ type: "execution", id });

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

test("a call parked on a result survives losing memory, with its socket", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, null, true, false]);
  assert.equal(harness.reply("a", 2), undefined);

  harness.restart();

  harness.message("a", "put_result", [child, ["raw", 7, []]]);
  assert.equal(harness.reply("a", 2)[2].value[1], 7);
});

test("a parked call's timeout survives losing memory", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, 5_000, false, false]);

  harness.restart();
  harness.advance(5_000);
  assert.equal(harness.reply("a", 2)[2], null);
});

test("a parked call is dropped with its connection, for the worker to send again", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, null, true, false]);
  harness.disconnect("a");
  const { count } = harness.sql.get<{ count: number }>(
    "SELECT count(*) AS count FROM parked_calls",
  )!;
  assert.equal(count, 0);
});

test("waiting with suspense frees the slot, and resumes on the result", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  const [run, step] = parent.split(":");
  harness.call("a", 2, "select", [[handle(child)], parent, 0, true, false]);
  const successor = `${run}:${step}:2`;
  assert.ok(!harness.executes("a").includes(successor), "held until the child has an answer");
  assert.ok(harness.sent.some((s) => s.frame[1]?.command === "abort"));

  harness.message("a", "notify_terminated", [[parent]]);
  harness.message("a", "put_result", [child, ["raw", 7, []]]);
  assert.ok(harness.executes("a").includes(successor));
});

test("a gate survives losing memory", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  const [run, step] = parent.split(":");
  harness.call("a", 2, "select", [[handle(child)], parent, 0, true, false]);

  harness.restart();

  const successor = `${run}:${step}:2`;
  assert.ok(!harness.executes("a").includes(successor));
  harness.message("a", "put_result", [child, ["raw", 7, []]]);
  harness.message("a", "notify_terminated", [[child]]);
  assert.ok(harness.executes("a").includes(successor));
});

test("a retry carries whoever was waiting over to the next attempt", () => {
  const { harness, workspace } = setup();
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  const { parent, child } = harness.family(workspace, retries);
  harness.call("a", 2, "select", [[handle(child)], parent, null, true, false]);

  harness.message("a", "put_error", [child, ["Boom", "failed", []]]);
  assert.equal(harness.reply("a", 2), undefined, "the failure isn't the final answer");
  harness.message("a", "notify_terminated", [[child]]);

  const [run, step] = child.split(":");
  harness.message("a", "put_result", [`${run}:${step}:2`, ["raw", 7, []]]);
  assert.equal(harness.reply("a", 2)[2].value[1], 7);
});

test("retries stop at the limit, and the last failure is the answer", () => {
  const { harness, workspace } = setup();
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  const { parent, child } = harness.family(workspace, retries);
  const [run, step] = child.split(":");
  harness.call("a", 2, "select", [[handle(child)], parent, null, true, false]);

  for (const attempt of [1, 2]) {
    const id = `${run}:${step}:${attempt}`;
    harness.message("a", "put_error", [id, ["Boom", "failed", []]]);
    harness.message("a", "notify_terminated", [[id]]);
  }
  assert.equal(harness.reply("a", 2)[2].status, "error");
  assert.ok(!harness.executes("a").includes(`${run}:${step}:3`));
});

// A parent, with a worker able to run it and two things at once.
function parent(harness: Harness, workspace: string, targets = ["ok", "child"]) {
  harness.worker("a", workspace, targets);
  harness.message("a", "declare_targets", [{ test: { workflow: targets } }, 0]);
  return harness.submit(workspace).executionId as string;
}

const CACHE = { params: true, max_age_ms: null, namespace: null, version: null };

test("a cache entry stands alone: a hit needs nothing of the run that produced it", () => {
  const { harness, workspace } = setup();
  const first = parent(harness, workspace);
  const original = harness.child("a", 1, first, "child", [["raw", 42, []]], { cache: CACHE });
  harness.finish("a", original, 84);
  harness.finish("a", first);

  const { id } = harness.sql.get<{ id: number }>(
    "SELECT id FROM runs WHERE external_id = ?",
    original.split(":")[0]!,
  )!;
  harness.sql.run("DELETE FROM execution_dependencies WHERE run_id = ?", id);
  harness.sql.run("DELETE FROM executions WHERE run_id = ?", id);
  harness.sql.run("DELETE FROM steps WHERE run_id = ?", id);
  harness.sql.run("DELETE FROM runs WHERE id = ?", id);
  harness.restart();

  const second = harness.submit(workspace).executionId as string;
  const hit = harness.child("a", 2, second, "child", [["raw", 42, []]], { cache: CACHE });
  assert.ok(!harness.executes("a").includes(hit));
  const { result, completion } = harness.execution(workspace, hit);
  assert.equal(completion.kind, "cached");
  assert.equal(result.type, "cached");
  assert.equal(result.execution.executionId, original);
  assert.equal(result.result.value.data, 84);
});

test("a cached result can be too old, and a failure or cancellation isn't cached", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const options = { cache: { ...CACHE, max_age_ms: 1000 } };
  const args = [["raw", 1, []]];

  const failed = harness.child("a", 1, root, "child", args, options);
  harness.message("a", "put_error", [failed, ["E", "no", []]]);
  harness.message("a", "notify_terminated", [[failed]]);
  const cancelled = harness.child("a", 2, root, "child", args, options);
  assert.ok(harness.executes("a").includes(cancelled), "a failure isn't reused");
  harness.message("a", "put_result", [cancelled, ["raw", 1, []]]);
  harness.call("a", 3, "cancel", [[handle(cancelled)], root]);
  harness.message("a", "notify_terminated", [[cancelled]]);

  const fresh = harness.child("a", 4, root, "child", args, options);
  assert.ok(harness.executes("a").includes(fresh), "a cancellation isn't reused");
  harness.finish("a", fresh);
  const hit = harness.child("a", 5, root, "child", args, options);
  assert.equal(harness.execution(workspace, hit).completion.kind, "cached");

  harness.now += 1001;
  const stale = harness.child("a", 6, root, "child", args, options);
  assert.ok(harness.executes("a").includes(stale));
});

test("an identical execution in flight is found after a restart, and followed", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const args = [["raw", 1, []]];
  const running = harness.child("a", 1, root, "child", args, { cache: CACHE });
  harness.restart();
  const waiting = harness.child("a", 2, root, "child", args, { cache: CACHE });
  assert.ok(!harness.executes("a").includes(waiting));
  assert.equal(harness.execution(workspace, waiting).result.result, null);

  harness.call("a", 3, "select", [[handle(waiting)], root, null, false]);
  harness.restart();
  harness.finish("a", running, 7);
  assert.equal(harness.reply("a", 3)[2].value[1], 7);
  assert.equal(harness.execution(workspace, waiting).result.result.value.data, 7);
});

test("defer leaves the last of a key, across a restart before the timer", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const options = { defer: { params: true }, delayMs: 1000 };
  const first = harness.child("a", 1, root, "child", [["raw", 1, []]], options);
  harness.restart();
  harness.now += 10;
  const second = harness.child("a", 2, root, "child", [["raw", 1, []]], options);
  const other = harness.child("a", 3, root, "child", [["raw", 2, []]], options);

  assert.equal(harness.execution(workspace, first).completion.kind, "deferred");
  harness.advance(2000, { hibernating: true });
  const executes = harness.executes("a");
  assert.ok(!executes.includes(first));
  assert.ok(executes.includes(second));
  assert.ok(executes.includes(other));

  harness.finish("a", second, 5);
  const { result } = harness.execution(workspace, first);
  assert.equal(result.type, "deferred");
  assert.equal(result.execution.executionId, second);
  assert.equal(result.result.value.data, 5);
});

test("an execution given to a worker can't be deferred to", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const options = { defer: { params: true } };
  const first = harness.child("a", 1, root, "child", [], options);
  harness.restart();
  const second = harness.child("a", 2, root, "child", [], options);
  assert.deepEqual(
    harness.executes("a").filter((id) => id === first || id === second),
    [first, second],
  );
});

test("work that came due while hibernating is still checked against the cache", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const args = [["raw", 1, []]];
  harness.finish("a", harness.child("a", 1, root, "child", args, { cache: CACHE }), 2);
  const delayed = harness.child("a", 2, root, "child", args, { cache: CACHE, delayMs: 100 });
  harness.now += 500;
  harness.restart();
  harness.advance(0, { hibernating: true });
  assert.ok(!harness.executes("a").includes(delayed));
  assert.equal(harness.execution(workspace, delayed).completion.kind, "cached");
});

test("a child workflow gets a run of its own, and is reached by cancelling", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const step = harness.child("a", 1, root, "child", [], { type: "workflow", delayMs: 100 });
  assert.equal(harness.execution(workspace, step).result, null);
  harness.advance(100, { hibernating: true });

  const { result, completion } = harness.execution(workspace, step);
  assert.equal(result.type, "spawned");
  assert.equal(completion.kind, "spawned");
  const spawned = result.execution.executionId as string;
  assert.notEqual(spawned.split(":")[0], root.split(":")[0]);
  assert.equal(completion.successor.id, spawned);
  assert.ok(harness.executes("a").includes(spawned), "a worker runs the new run");
  assert.ok(!harness.executes("a").includes(step), "and not the step");
  assert.equal(harness.topic(workspace, spawned.split(":")[0]!).parent.executionId, step);

  harness.restart();
  harness.post("cancel_execution", { workspaceId: workspace, executionId: root });
  assert.equal(harness.execution(workspace, spawned).completion.kind, "cancelled");
  assert.equal(harness.execution(workspace, step).result.result.type, "cancelled");
  const aborts = harness.sent.filter((s) => s.frame[1]?.command === "abort");
  assert.ok(aborts.some((s) => s.frame[1].params[0] === spawned));
});

test("what a spawned run returns reaches whoever waited on the step", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const step = harness.child("a", 1, root, "child", [], { type: "workflow" });
  harness.call("a", 2, "select", [[handle(step)], root, null, false]);
  const { result } = harness.execution(workspace, step);
  harness.restart();
  harness.finish("a", result.execution.executionId, 9);
  assert.equal(harness.reply("a", 2)[2].value[1], 9);
});

test("requires and accepts survive a restart, and one tag can't block another", () => {
  const { harness, workspace } = setup();
  const session = (provides: unknown, accepts: unknown) =>
    harness.post("create_session", { workspaceId: workspace, provides, accepts }).sessionId;
  const connect = (conn: string, sessionId: string, targets: string[]) => {
    const token = Buffer.from(sessionId).toString("base64url");
    const upgrade = harness.engine.upgrade({
      method: "GET",
      path: "/worker",
      query: { workspaceId: workspace },
      headers: { "sec-websocket-protocol": `session.${token}, v1` },
      body: "",
    });
    assert.ok(upgrade.ok);
    harness.sockets.set(conn, upgrade.attachment);
    harness.engine.opened(conn, upgrade.attachment);
    harness.message(conn, "declare_targets", [{ test: { workflow: targets } }, 0]);
  };
  connect("plain", session({}, {}), ["ok", "child"]);
  connect("gpu", session({ gpu: ["a"] }, {}), ["child"]);
  connect("picky", session({}, { pool: ["x"] }), ["child"]);
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  assert.ok(harness.executes("plain").includes(root));
  const needsGpu = harness.child("plain", 1, root, "child", [], { requires: { gpu: ["a"] } });
  const needsNothing = harness.child("plain", 2, root, "child", [], {});
  const needsPool = harness.child("plain", 3, root, "child", [], { requires: { pool: ["x"] } });
  const needsMissing = harness.child("plain", 4, root, "child", [], { requires: { gpu: ["b"] } });
  const free = harness.child("plain", 5, root, "child", [], {});
  assert.ok(harness.executes("gpu").includes(needsGpu));
  assert.ok(harness.executes("picky").includes(needsPool), "an accepted tag satisfies a requirement");
  assert.ok(!harness.executes("picky").includes(needsNothing), "accepts means nothing else");
  assert.ok(
    [...harness.executes("plain"), ...harness.executes("gpu")].includes(free),
    "the unmatched don't hold up the rest",
  );
  for (const conn of ["plain", "gpu", "picky"]) {
    assert.ok(!harness.executes(conn).includes(needsMissing));
  }
});

test("a child inherits the run's requires, and can drop them", () => {
  const { harness, workspace } = setup();
  harness.worker("plain", workspace, ["child"]);
  const { sessionId } = harness.post("create_session", {
    workspaceId: workspace,
    provides: { gpu: ["a"] },
  });
  const token = Buffer.from(sessionId).toString("base64url");
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/worker",
    query: { workspaceId: workspace },
    headers: { "sec-websocket-protocol": `session.${token}, v1` },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set("gpu", upgrade.attachment);
  harness.engine.opened("gpu", upgrade.attachment);
  harness.message("gpu", "declare_targets", [{ test: { workflow: ["ok"] } }, 0]);

  const { executionId: root, runId } = harness.post("submit_workflow", {
    workspaceId: workspace,
    module: "test",
    target: "ok",
    arguments: [],
    requires: { gpu: ["a"] },
  });
  assert.ok(harness.executes("gpu").includes(root));
  const inherits = harness.child("gpu", 1, root, "child", []);
  const drops = harness.child("gpu", 2, root, "child", [], { requires: { gpu: [] } });
  assert.ok(!harness.executes("plain").includes(inherits));
  assert.ok(harness.executes("plain").includes(drops));
  const topic = harness.topic(workspace, runId);
  assert.deepEqual(topic.requires, { gpu: ["a"] });
  assert.deepEqual(topic.steps[`${runId}:3`].requires, { gpu: [] });
});

test("memo returns the same step, links it once, and doesn't reuse a failure", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const args = [["raw", 1, []]];
  const first = harness.child("a", 1, root, "child", args, { memo: true });
  harness.restart();
  assert.equal(harness.child("a", 2, root, "child", args, { memo: true }), first);

  const other = harness.child("a", 3, root, "ok", [], {});
  assert.equal(harness.child("a", 4, other, "child", args, { memo: true }), first);
  harness.child("a", 5, other, "child", args, { memo: true });
  const children = harness.execution(workspace, other).children;
  assert.equal(children.length, 1);
  assert.equal(children[0].stepId, first.slice(0, first.lastIndexOf(":")));
  assert.equal(harness.execution(workspace, root).children.length, 2);

  harness.message("a", "put_error", [first, ["E", "no", []]]);
  assert.notEqual(harness.child("a", 6, root, "child", args, { memo: true }), first);
});

test("a run's memo reaches its children unless they say otherwise", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"]);
  const { executionId: root } = harness.post("submit_workflow", {
    workspaceId: workspace,
    module: "test",
    target: "ok",
    arguments: [],
    memo: true,
  });
  const first = harness.child("a", 1, root, "child", []);
  assert.equal(harness.child("a", 2, root, "child", []), first);
  assert.notEqual(harness.child("a", 3, root, "child", [], { memo: false }), first);
});

test("a recurrent step goes round on null, after its delay, and stops on a value", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const options = { recurrent: true, delayMs: 100 };
  const first = harness.child("a", 1, root, "child", [], options);
  harness.advance(100);
  harness.call("a", 2, "select", [[handle(first)], root, null, false]);
  harness.finish("a", first, null);
  harness.restart();
  const [run, step] = first.split(":");
  const second = `${run}:${step}:2`;
  assert.ok(!harness.executes("a").includes(second), "it keeps its delay");
  assert.equal(harness.reply("a", 2), undefined, "nothing has been returned yet");
  harness.advance(100, { hibernating: true });
  assert.ok(harness.executes("a").includes(second));

  const execution = harness.execution(workspace, first);
  assert.equal(execution.completion.kind, "recurred");
  assert.equal(execution.result.type, "recurred");
  assert.equal(execution.result.successor, 2);

  harness.finish("a", second, "done");
  assert.equal(harness.reply("a", 2)[2].value[1], "done");
  harness.advance(1000, { hibernating: true });
  assert.ok(!harness.executes("a").includes(`${run}:${step}:3`));
});

test("usage is what was assigned in a period, by why each attempt was made, and what began in it, for the project or a workspace", () => {
  const { harness, workspace } = setup();
  const HOUR = 60 * 60 * 1000;
  const start = harness.now;
  const none = { first: 0, retry: 0, rerun: 0, resume: 0, recurrence: 0 };
  const used = (from = start, to = start + HOUR) => harness.engine.usage(from, to);
  assert.deepEqual(used(), { attempts: none, runs: 0, sessions: 0 });
  assert.equal(harness.engine.used, 0);

  // A run with no worker to take it has started, but nothing's been assigned.
  const root = harness.submit(workspace).executionId as string;
  const [run, rootStep] = root.split(":");
  assert.deepEqual(used(), { attempts: none, runs: 1, sessions: 0 });
  harness.worker("a", workspace, ["ok", "child"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 0]);
  assert.deepEqual(used(), { attempts: { ...none, first: 1 }, runs: 1, sessions: 1 });
  assert.equal(harness.engine.used, 3, "a run, a session and an attempt");

  // A failure that's retried.
  harness.now += 1000;
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  harness.call("a", 1, "submit", [
    "test", "child", "task", [], root, null, null, null, null, null, 0, retries,
  ]);
  const failing = harness.reply("a", 1)[2][0] as string;
  harness.message("a", "put_error", [failing, ["Boom", "failed", []]]);
  harness.message("a", "notify_terminated", [[failing]]);
  harness.advance(1);
  const retried = `${failing.slice(0, failing.lastIndexOf(":"))}:2`;
  assert.ok(harness.executes("a").includes(retried));
  harness.finish("a", retried);

  // A step that goes round again.
  const recurring = harness.child("a", 2, root, "child", [], { recurrent: true });
  harness.finish("a", recurring, null);
  harness.advance(1);
  harness.finish("a", `${recurring.slice(0, recurring.lastIndexOf(":"))}:2`, "done");

  // One that's served from the cache was never assigned.
  const args = [["raw", 1, []]];
  harness.finish("a", harness.child("a", 3, root, "child", args, { cache: CACHE }), 3);
  harness.child("a", 4, root, "child", args, { cache: CACHE });

  // The run's own step suspends for a child, and is resumed by its result.
  const awaited = harness.child("a", 5, root, "child", []);
  harness.call("a", 6, "select", [[handle(awaited)], root, 0, true, false]);
  harness.message("a", "notify_terminated", [[root]]);
  harness.finish("a", awaited);
  const resumed = `${run}:${rootStep}:2`;
  assert.ok(harness.executes("a").includes(resumed));

  const hour = { ...none, first: 5, retry: 1, recurrence: 1, resume: 1 };
  assert.deepEqual(used(), { attempts: hour, runs: 1, sessions: 1 });

  // In the next hour, someone runs the step again.
  harness.now = start + HOUR + 5;
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:${rootStep}` });
  assert.deepEqual(used(), { attempts: hour, runs: 1, sessions: 1 }, "the hour before is as it was");
  assert.deepEqual(used(start + HOUR, start + 2 * HOUR), {
    attempts: { ...none, rerun: 1 },
    runs: 0,
    sessions: 0,
  });

  // And again in a workspace of its own, which is where that attempt is
  // counted, though the run is still one that the other started.
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("b", derived, ["ok", "child"]);
  harness.post("rerun_step", { workspaceId: derived, stepId: `${run}:${rootStep}` });
  const within = (id: string, from = start + HOUR) => harness.engine.usage(from, from + HOUR, id);
  assert.deepEqual(within(derived), { attempts: { ...none, rerun: 1 }, runs: 0, sessions: 1 });
  assert.deepEqual(within(workspace), { attempts: { ...none, rerun: 1 }, runs: 0, sessions: 0 });
  assert.deepEqual(within(workspace, start), { attempts: hour, runs: 1, sessions: 1 });
  assert.deepEqual(within(derived, start), { attempts: none, runs: 0, sessions: 0 });
  assert.deepEqual(within("nowhere"), { attempts: none, runs: 0, sessions: 0 });
  assert.deepEqual(used(start + HOUR, start + 2 * HOUR), {
    attempts: { ...none, rerun: 2 },
    runs: 0,
    sessions: 1,
  });

  // It's all read from what's stored, so losing memory changes none of it,
  // other than that there's nothing new to count.
  harness.restart();
  assert.equal(harness.engine.used, 0);
  assert.deepEqual(used(), { attempts: hour, runs: 1, sessions: 1 });
  assert.deepEqual(used(start, start + 2 * HOUR).attempts, { ...hour, rerun: 2 });
  assert.deepEqual(within(derived).attempts, { ...none, rerun: 1 });
  assert.equal(harness.engine.connected, 2);
});

test("a workspace's executions topic counts what's assigned in it, by the hour, as it happens", () => {
  const { harness, workspace } = setup();
  const HOUR = 60 * 60 * 1000;
  const hour = (at: number) => String(Math.floor(at / HOUR));
  const start = harness.now;
  const counts = harness.subscribe("t", 1, `workspaces/${workspace}/executions`);
  assert.deepEqual(counts(), {});

  // Nothing's counted until a worker's given it.
  const root = harness.submit(workspace).executionId as string;
  assert.deepEqual(counts(), {});
  harness.worker("a", workspace, ["ok", "child"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 0]);
  assert.deepEqual(counts(), { [hour(start)]: 1 });
  harness.finish("a", harness.child("a", 1, root, "child", []));
  assert.deepEqual(counts(), { [hour(start)]: 2 });

  // The next hour's are counted on their own.
  harness.now = start + HOUR;
  harness.finish("a", harness.child("a", 2, root, "child", []));
  assert.deepEqual(counts(), { [hour(start)]: 2, [hour(start + HOUR)]: 1 });

  // As is another workspace's, which isn't this one's.
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  const derivedCounts = harness.subscribe("t", 2, `workspaces/${derived}/executions`);
  harness.worker("b", derived, ["ok", "child"]);
  const [run, step] = root.split(":");
  harness.post("rerun_step", { workspaceId: derived, stepId: `${run}:${step}` });
  assert.deepEqual(derivedCounts(), { [hour(start + HOUR)]: 1 });
  assert.deepEqual(counts(), { [hour(start)]: 2, [hour(start + HOUR)]: 1 });

  // Built afresh, it's the same, and only goes back 31 days.
  assert.deepEqual(harness.get(`workspaces/${workspace}/executions`), counts());
  harness.now = start + 31 * 24 * HOUR;
  assert.deepEqual(harness.get(`workspaces/${workspace}/executions`), { [hour(start + HOUR)]: 1 });
  assert.deepEqual(harness.get("workspaces/nowhere/executions"), { error: "not_found" });
});

test("a pause holds everything back across a restart, and a resume looks again", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const args = [["raw", 1, []]];
  harness.finish("a", harness.child("a", 1, root, "child", args, { cache: CACHE }), 3);

  harness.post("pause_workspace", { workspaceId: workspace });
  harness.restart();
  const cached = harness.child("a", 2, root, "child", args, { cache: CACHE });
  const spawn = harness.child("a", 3, root, "child", [], { type: "workflow" });
  const plain = harness.submit(workspace).executionId as string;
  assert.equal(harness.execution(workspace, cached).completion, null);
  assert.equal(harness.execution(workspace, spawn).result, null);
  assert.ok(!harness.executes("a").includes(plain));

  harness.restart();
  harness.post("resume_workspace", { workspaceId: workspace });
  assert.equal(harness.execution(workspace, cached).completion.kind, "cached");
  assert.equal(harness.execution(workspace, spawn).completion.kind, "spawned");
  assert.ok(!harness.executes("a").includes(spawn));
  assert.ok(harness.executes("a").includes(plain));
});

test("a re-run in a derived workspace stays out of the base's view of the run", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace);
  const { runId, stepId, executionId } = harness.submit(workspace);
  harness.finish("a", executionId);

  const { attempt } = harness.post("rerun_step", { workspaceId: derived, stepId });
  assert.equal(attempt, 2);
  assert.deepEqual(Object.keys(harness.topic(workspace, runId).steps[stepId].attempts), ["1"]);
  assert.deepEqual(Object.keys(harness.topic(derived, runId).steps[stepId].attempts), ["1", "2"]);
  const { id: sibling } = harness.post("create_workspace", { name: "sibling" });
  const refused = harness.post("rerun_step", { workspaceId: sibling, stepId });
  assert.deepEqual(refused.details, { workspaceId: "invalid" });
  assert.equal(harness.post("rerun_step", { workspaceId: derived, stepId: `${runId}:9` }).error, "not_found");
  for (const malformed of [runId, `${runId}:0`, `${runId}:x`, `${stepId}:1`]) {
    const refused = harness.post("rerun_step", { workspaceId: derived, stepId: malformed });
    assert.deepEqual(refused.details, { stepId: "invalid" });
  }
});

test("a cache hit reaches through a workspace's bases, and no further", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const args = [["raw", 1, []]];
  harness.finish("a", harness.child("a", 1, root, "child", args, { cache: CACHE }), 3);
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  const { id: sibling } = harness.post("create_workspace", { name: "sibling" });

  const inDerived = (conn: string, space: string) => {
    harness.worker(conn, space, ["ok", "child"]);
    const start = harness.submit(space).executionId as string;
    return harness.child(conn, 1, start, "child", args, { cache: CACHE });
  };
  harness.restart();
  assert.equal(harness.execution(derived, inDerived("b", derived)).completion.kind, "cached");
  assert.equal(harness.execution(sibling, inDerived("c", sibling)).completion, null);
});

test("archiving a workspace ends what's in it, and needs nothing to build on it", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  const refused = harness.post("archive_workspace", { workspaceId: workspace });
  assert.deepEqual(refused.details, { workspaceId: "has_dependencies" });

  harness.worker("a", derived);
  const { executionId } = harness.submit(derived);
  harness.post("archive_workspace", { workspaceId: derived });
  assert.ok(harness.closes.some((c) => c.reason === "workspace_not_found"));
  assert.equal(harness.submit(derived).error, "not_found");
  harness.restart();
  assert.equal(harness.sql.get<{ kind: string }>(
    "SELECT completion_kind AS kind FROM executions WHERE step = 1 AND attempt = 1",
  )!.kind, "cancelled");
  assert.ok(executionId);
  assert.ok(harness.post("create_workspace", { name: "derived" }).id, "the name is free again");
  assert.equal(harness.post("archive_workspace", { workspaceId: workspace }), null);
});

test("dependencies show what's outstanding, following a retry", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  harness.call("a", 1, "submit", [
    "test", "child", "task", [], root, null, null, null, null, null, 0, retries, null, null, 0,
  ]);
  const producer = harness.reply("a", 1)[2][0] as string;
  const consumer = harness.child(
    "a",
    2,
    root,
    "child",
    [["raw", null, [["execution", producer]]]],
    { waitFor: [0] },
  );
  const dependency = () => harness.execution(workspace, consumer).dependencies[producer];
  assert.equal(dependency().type, "result");
  assert.equal(dependency().execution.executionId, producer);
  assert.equal(dependency().pending, true);

  harness.message("a", "put_error", [producer, ["E", "no", []]]);
  harness.message("a", "notify_terminated", [[producer]]);
  harness.restart();
  assert.equal(dependency().pending, true, "a retry is still what it's waiting for");
  assert.ok(!harness.executes("a").includes(consumer));

  const [run, step] = producer.split(":");
  harness.advance(1);
  harness.finish("a", `${run}:${step}:2`);
  assert.equal(dependency().pending, false);
  assert.ok(harness.executes("a").includes(consumer));

  harness.call("a", 3, "select", [[handle(producer)], root, 0, false]);
  const read = harness.execution(workspace, root).dependencies[producer];
  assert.equal(read.type, "result");
  assert.equal(read.pending, false);
});

test("an asset is one row however many files it has, and the same one twice", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const key = "a".repeat(64);
  const entries = { "a/one.txt": [key, 3, {}], "a/two.txt": [key, 4, { x: 1 }] };
  harness.call("a", 1, "put_asset", [root, "named", entries]);
  const [id, name, count, size] = harness.reply("a", 1)[2];
  assert.deepEqual([name, count, size], ["named", 2, 7]);
  harness.call("a", 2, "put_asset", [root, "named", entries]);
  assert.equal(harness.reply("a", 2)[2][0], id);
  harness.call("a", 3, "put_asset", [root, "other", entries]);
  assert.notEqual(harness.reply("a", 3)[2][0], id);
  const { count: rows } = harness.sql.get<{ count: number }>(
    "SELECT count(*) AS count FROM assets",
  )!;
  assert.equal(rows, 2);

  harness.call("a", 4, "get_asset", [id, root]);
  assert.deepEqual(harness.reply("a", 4)[2], entries);
  const execution = harness.execution(workspace, root);
  assert.equal(execution.assets[id].totalSize, 7);
  assert.equal(execution.dependencies[id].type, "asset");
  assert.equal(execution.dependencies[id].asset.name, "named");

  // A reference carries the asset with it, on the wire and in what's cached.
  const child = harness.child("a", 5, root, "child", [["raw", 1, [["asset", id]]]], {
    cache: CACHE,
  });
  const frame = harness.sent.find(
    (s) => s.frame[1]?.command === "execute" && s.frame[1].params[0] === child,
  )!;
  assert.deepEqual(frame.frame[1].params[3][0][2], [["asset", id, "named", 2, 7]]);
  harness.message("a", "put_result", [child, ["raw", 1, [["asset", id]]]]);
  harness.message("a", "notify_terminated", [[child]]);
  const { result } = harness.sql.get<{ result: string }>("SELECT result FROM cache_entries")!;
  const reference = JSON.parse(result).value.references[0];
  assert.equal(reference.asset.totalCount, 2);
});

test("a timer that fires early, with nothing due yet, is set again", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  harness.post("submit_workflow", {
    workspaceId: workspace,
    module: "test",
    target: "ok",
    arguments: [],
    delayMs: 100,
  });
  const due = harness.wakeAt!;
  harness.now = due - 1;
  harness.wakeAt = null; // spent, as a fired timer is
  harness.engine.wake();
  assert.equal(harness.wakeAt, due);
});

// A root execution that's asked a question, as a worker would.
function asked(harness: Harness, workspace: string) {
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 1, "submit_input", [root, "Name?", {}, null, null, null, null, null, null]);
  const input = harness.reply("a", 1)[2] as string;
  return { root, input, handle: { type: "input", id: input } };
}

test("a call parked on an input survives losing memory, and gets the answer", () => {
  const { harness, workspace } = setup();
  const { root, input, handle } = asked(harness, workspace);
  harness.call("a", 2, "select", [[handle], root, null, true, false]);
  assert.equal(harness.reply("a", 2), undefined);

  harness.restart();

  assert.deepEqual(harness.post("respond_input", { inputId: input, value: "Alice" }), {});
  assert.deepEqual(harness.reply("a", 2)[2], {
    winner: 0,
    status: "ok",
    value: ["raw", "Alice", []],
  });
});

test("a suspension on an input is released by its answer, after losing memory", () => {
  const { harness, workspace } = setup();
  const { root, input, handle } = asked(harness, workspace);
  harness.call("a", 2, "select", [[handle], root, 0, true, false]);
  harness.message("a", "notify_terminated", [[root]]);
  const [run, step] = root.split(":");
  const successor = `${run}:${step}:2`;
  assert.ok(!harness.executes("a").includes(successor), "held until it's answered");

  harness.restart();

  harness.post("dismiss_input", { inputId: input });
  assert.ok(harness.executes("a").includes(successor));
  harness.call("a", 3, "select", [[handle], successor, 0, false, false]);
  assert.deepEqual(harness.reply("a", 3)[2], { winner: 0, status: "dismissed" });
});

test("an input is answered once, and only with what its schema allows", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const schema = JSON.stringify({ type: "object", required: ["n"], properties: { n: { type: "integer" } } });
  harness.call("a", 1, "submit_input", [root, "N?", {}, schema, "k", null, null, null, null]);
  const input = harness.reply("a", 1)[2] as string;
  harness.call("a", 2, "submit_input", [root, "N?", {}, schema, "k", null, null, null, null]);
  assert.equal(harness.reply("a", 2)[2], input, "the same key is the same input");

  assert.equal(harness.post("respond_input", { inputId: input, value: { n: "x" } }).error, "validation_failed");
  assert.deepEqual(harness.post("respond_input", { inputId: input, value: { n: 1 } }), {});
  assert.equal(harness.post("respond_input", { inputId: input, value: { n: 2 } }).error, "already_responded");
  assert.deepEqual(harness.post("get_input", { inputId: input }).response.value, { n: 1 });
});

const checkpointsOf = (harness: Harness, id: string) =>
  harness.sent.find((s) => s.frame[1]?.command === "execute" && s.frame[1].params[0] === id)!
    .frame[1].params[8];

test("checkpoints are handed on across suspensions and losing memory, and a reset stays reset", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const first = harness.submit(workspace).executionId as string;
  const [run, step] = first.split(":");
  const attempt = (n: number) => `${run}:${step}:${n}`;
  assert.deepEqual(checkpointsOf(harness, first), {});

  harness.call("a", 1, "checkpoint_update", [
    first, { cursor: ["raw", 1, []], batch: ["raw", "a", []] }, [],
  ]);
  harness.message("a", "suspend", [first, null]);
  harness.message("a", "notify_terminated", [[first]]);
  harness.call("a", 2, "checkpoint_update", [first, { cursor: ["raw", 999, []] }, []]);
  assert.equal(harness.sent.at(-1)!.frame[2], "execution_completed");

  harness.restart();
  assert.deepEqual(checkpointsOf(harness, attempt(2)), {
    cursor: ["raw", 1, []],
    batch: ["raw", "a", []],
  });
  harness.call("a", 3, "checkpoint_update", [attempt(2), {}, ["cursor"]]);
  harness.message("a", "suspend", [attempt(2), null]);
  harness.message("a", "notify_terminated", [[attempt(2)]]);

  harness.restart();
  assert.deepEqual(checkpointsOf(harness, attempt(3)), { batch: ["raw", "a", []] });
  harness.message("a", "suspend", [attempt(3), null]);
  harness.message("a", "notify_terminated", [[attempt(3)]]);
  assert.deepEqual(checkpointsOf(harness, attempt(4)), { batch: ["raw", "a", []] });

  const shown = harness.execution(workspace, attempt(2)).checkpoints;
  assert.deepEqual(Object.keys(shown.before).sort(), ["batch", "cursor"]);
  assert.deepEqual(Object.keys(shown.after), ["batch"]);
});

const LIMIT_ONE = { limit: 1 };

// What the queue shows holding back each execution, by type.
function gates(harness: Harness, workspace: string, type: string) {
  const queue = harness.get(`workspaces/${workspace}/queue`);
  return Object.fromEntries(
    Object.entries(queue as Record<string, any>)
      .map(([id, entry]) => [id, entry.dependencies.filter((d: any) => d.type === type)])
      .filter(([, found]) => found.length > 0),
  );
}

test("a concurrency permit held across losing memory still holds, until completion", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const first = harness.child("a", 1, root, "child", [["raw", 1, []]], { concurrency: LIMIT_ONE });
  const second = harness.child("a", 2, root, "child", [["raw", 2, []]], { concurrency: LIMIT_ONE });
  assert.ok(harness.executes("a").includes(first));
  assert.ok(!harness.executes("a").includes(second));

  // Who holds the permit is rebuilt from the active executions, before anything
  // has happened to look at the queue again.
  harness.restart();
  const gated = gates(harness, workspace, "concurrency");
  assert.deepEqual(Object.keys(gated), [second]);
  assert.deepEqual(gated[second][0].holders, [first]);
  assert.equal(gated[second][0].limit, 1);

  harness.restart();
  harness.message("a", "record_heartbeats", [{ [first]: 1, [root]: 1 }]);
  assert.ok(!harness.executes("a").includes(second), "still held after a restart");
  harness.restart();
  harness.finish("a", first);
  assert.ok(harness.executes("a").includes(second));
  assert.deepEqual(gates(harness, workspace, "concurrency"), {});
});

test("a group's limit holds its children, in the order they came, and survives losing memory", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  harness.message("a", "register_group", [root, 0, "batch", 1]);
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  harness.call("a", 1, "submit", [
    "test", "child", "task", [["raw", 1, []]], root, 0, null, null, null, null, 0, retries,
  ]);
  const first = harness.reply("a", 1)[2][0] as string;
  const second = harness.child("a", 2, root, "child", [["raw", 2, []]], { group: 0 });
  // Not in the group, so neither counted nor held.
  const outside = harness.child("a", 3, root, "child", [["raw", 3, []]]);
  assert.ok(harness.executes("a").includes(first));
  assert.ok(harness.executes("a").includes(outside));
  assert.ok(!harness.executes("a").includes(second));

  harness.restart();
  const gated = gates(harness, workspace, "group");
  assert.deepEqual(Object.keys(gated), [second]);
  assert.equal(gated[second][0].key, `${root}/0`);
  assert.equal(gated[second][0].parent, root);
  assert.deepEqual(gated[second][0].holders, [first]);

  // A crash is retried, and the retry comes after what was already waiting,
  // though it's in line first.
  harness.now += 1;
  harness.message("a", "record_heartbeats", [{ [first]: 1, [root]: 1, [outside]: 1 }]);
  harness.message("a", "notify_terminated", [[first]]);
  const [run, step] = first.split(":");
  const retry = `${run}:${step}:2`;
  assert.ok(harness.executes("a").includes(second));
  assert.ok(!harness.executes("a").includes(retry));
  harness.restart();
  harness.finish("a", second);
  harness.advance(0);
  assert.ok(harness.executes("a").includes(retry));
});

test("the run topics, kept up to date, match what they'd be built as afresh", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace, ["ok", "child", "leaf"]);
  const [run] = root.split(":");
  const base = `workspaces/${workspace}/runs/${run}`;
  harness.message("a", "register_group", [root, 0, "batch", 0]);
  const items = [1, 2, 3].map((x) =>
    harness.child("a", x, root, "child", [["raw", x, []]], { group: 0 }),
  );
  const ungrouped = harness.child("a", 4, root, "leaf", []);
  const paths = [
    base,
    `${base}/steps`,
    `${base}/executions/${root}/groups/0`,
    `${base}/executions/${items[1]}`,
  ];
  const held = paths.map((path, channel) => harness.subscribe("t", channel, path));
  const check = (when: string) => {
    for (const [i, path] of paths.entries()) {
      assert.deepEqual(held[i]!(), harness.get(path), `${path}, ${when}`);
    }
  };
  check("at first");

  // Under the first member, so that a re-run of it takes it out of view.
  const grandchild = harness.child("a", 5, items[0]!, "leaf", []);
  check("with a grandchild");
  harness.restart();
  harness.finish("a", grandchild);
  harness.finish("a", items[1]!);
  harness.finish("a", items[2]!);
  harness.finish("a", ungrouped);
  harness.message("a", "put_error", [items[0], ["Boom", "failed", []]]);
  harness.message("a", "notify_terminated", [[items[0]]]);
  check("once they've finished");

  const value = harness.get(base);
  assert.deepEqual(Object.keys(value.steps).sort(), [1, 2, 5, 6].map((n) => `${run}:${n}`));
  const opened = value.steps[`${run}:1`].executions["1"];
  assert.deepEqual(opened.groups["0"].members.byStatus, {
    assigning: 0, running: 0, completed: 2, errored: 1, aborted: 0, suspended: 0,
  });
  assert.equal(harness.get(paths[3]!).root, items[1]);
  assert.deepEqual(Object.keys(harness.get(paths[3]!).steps), [`${run}:3`]);

  const { attempt } = harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:2` });
  assert.equal(attempt, 2);
  check("after a re-run");
  assert.deepEqual(Object.keys(harness.get(base).steps).sort(), [1, 2, 5].map((n) => `${run}:${n}`));
  harness.restart();
  harness.finish("a", `${run}:2:2`);
  harness.finish("a", root);
  check("once it's all done");
  const group = harness.get(paths[2]!);
  assert.deepEqual(
    group.order.map((id: string) => group.members[id].status),
    ["completed", "completed", "completed"],
  );
  assert.equal(group.members[`${run}:2`].attempt, 2);
});

// A producer and a consumer, running side by side on one worker.
function streaming(harness: Harness, workspace: string, buffer: number | null = null) {
  harness.worker("a", workspace, ["producer", "consumer"]);
  const producer = harness.submit(workspace, "producer").executionId as string;
  const consumer = harness.submit(workspace, "consumer").executionId as string;
  harness.call("a", 1, "stream_register", [producer, 0, buffer]);
  const stream = harness.reply("a", 1)[2].id as string;
  return { producer, consumer, stream };
}

function commands(harness: Harness, command: string): any[][] {
  return harness.sent
    .filter((s) => s.frame[0] === 1 && s.frame[1].command === command)
    .map((s) => s.frame[1].params);
}

// What a subscription has been sent, by sequence, and how it was closed.
function received(harness: Harness, subscription: number) {
  const items = commands(harness, "stream_items")
    .filter((params) => params[1] === subscription)
    .flatMap((params) => params[2].map(([sequence]: [number]) => sequence));
  const closed = commands(harness, "stream_closed").filter((params) => params[1] === subscription);
  return { items, closed };
}

test("a stream subscription survives losing memory before every event, with nothing sent twice", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.restart();
  harness.message("a", "stream_subscribe", [7, consumer, stream, 0, null, 4]);

  for (let sequence = 0; sequence < 20; sequence++) {
    harness.restart();
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
    if (sequence % 3 === 2) {
      // Acknowledges everything so far, as a consumer that's caught up would.
      const { items } = received(harness, 7);
      harness.restart();
      harness.message("a", "stream_ack", [consumer, 7, items.length, items.at(-1)]);
    }
  }
  harness.restart();
  harness.message("a", "stream_close", [producer, 0, null]);
  for (let round = 0; round < 10 && received(harness, 7).closed.length === 0; round++) {
    const { items } = received(harness, 7);
    harness.restart();
    harness.message("a", "stream_ack", [consumer, 7, items.length, items.at(-1)]);
  }

  const { items, closed } = received(harness, 7);
  assert.deepEqual(items, [...Array(20).keys()]);
  assert.deepEqual(closed, [[consumer, 7, "complete", null]]);
});

test("delivery within a consumer's window writes nothing per item, and a restart still finds its place", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  for (let sequence = 0; sequence < 10; sequence++) {
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
    harness.message("a", "stream_ack", [consumer, 1, sequence + 1, sequence]);
  }
  const row = harness.sql.get<{ cursor: number; delivered: number }>(
    "SELECT cursor, delivered FROM stream_subscriptions",
  )!;
  assert.deepEqual({ ...row }, { cursor: 0, delivered: 0 }, "as it was when it started");

  harness.restart();
  harness.message("a", "stream_append", [producer, 0, 10, ["raw", 10, []]]);
  assert.deepEqual(received(harness, 1).items, [...Array(11).keys()]);
});

test("a lockstep producer is given one item's credit per acknowledgement, across losing memory", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace, 0);
  assert.deepEqual(commands(harness, "stream_demand"), [], "nothing until someone reads");
  harness.restart();
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  assert.deepEqual(commands(harness, "stream_demand"), [[producer, 0, 1]]);

  for (let sequence = 0; sequence < 5; sequence++) {
    harness.restart();
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
    assert.equal(commands(harness, "stream_demand").length, sequence + 1, "not for delivery alone");
    harness.restart();
    harness.message("a", "stream_ack", [consumer, 1, sequence + 1, sequence]);
    assert.deepEqual(commands(harness, "stream_demand").at(-1), [producer, 0, 1]);
    assert.equal(commands(harness, "stream_demand").length, sequence + 2);
  }
  assert.deepEqual(received(harness, 1).items, [0, 1, 2, 3, 4]);
});

test("a close held back for a slow consumer is still delivered after losing memory", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  for (let sequence = 0; sequence < 3; sequence++) {
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
  }
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.finish("a", producer);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 1]);
  assert.deepEqual(received(harness, 1), { items: [0], closed: [] });

  harness.restart();
  harness.message("a", "stream_ack", [consumer, 1, 1, 0]);
  assert.deepEqual(received(harness, 1), { items: [0, 1], closed: [] });
  harness.restart();
  harness.message("a", "stream_ack", [consumer, 1, 2, 1]);
  assert.deepEqual(received(harness, 1).items, [0, 1, 2]);
  assert.deepEqual(received(harness, 1).closed, [[consumer, 1, "complete", null]]);
});

test("a consumer suspended on a stream is released by the item, after losing memory", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace, 0);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", 0, []]]);
  harness.message("a", "suspend", [consumer, null, { stream_id: stream, sequence: 1 }]);
  harness.message("a", "notify_terminated", [[consumer]]);
  assert.deepEqual(commands(harness, "stream_timer_pause"), [[producer, 0, true]]);
  // Its wait is demand, though it no longer has a subscription to acknowledge with.
  assert.deepEqual(commands(harness, "stream_demand").at(-1), [producer, 0, 1]);
  const before = harness.executes("a").length;

  harness.restart();
  harness.message("a", "stream_append", [producer, 0, 1, ["raw", 1, []]]);
  const [run] = consumer.split(":");
  assert.equal(harness.executes("a").length, before + 1);
  assert.equal(harness.executes("a").at(-1), `${run}:1:2`);
  assert.deepEqual(commands(harness, "stream_timer_pause").at(-1), [producer, 0, false]);
});

test("a suspended producer's stream is paused, and carried on by the attempt that resumes it", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  const [run] = producer.split(":");
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", 0, []]]);
  harness.message("a", "suspend", [producer, null]);
  harness.message("a", "notify_terminated", [[producer]]);
  assert.deepEqual(received(harness, 1).closed, []);

  harness.restart();
  const resumed = harness.executes("a").at(-1)!;
  assert.equal(resumed, `${run}:1:2`);
  harness.call("a", 2, "stream_register", [resumed, 0]);
  assert.deepEqual(harness.reply("a", 2)[2], { id: stream, index: 0, head: 0 });
  harness.restart();
  harness.message("a", "stream_append", [resumed, 0, 1, ["raw", 1, []]]);
  harness.finish("a", resumed);
  assert.deepEqual(received(harness, 1).items, [0, 1]);
  // Finishing with its stream open means it died draining it.
  assert.deepEqual(received(harness, 1).closed, [[consumer, 1, "crashed", null]]);
  const streams = harness.topic(workspace, run!).steps[`${run}:1`].streams;
  assert.deepEqual(streams["0"].attempts, [1, 2]);
  assert.equal(streams["0"].closedBy, 2);
  assert.equal(streams["0"].reason, "crashed");
});

// Catalog

function publishes(harness: Harness, id: number, execution: string, path: string, value: unknown) {
  harness.call("a", id, "catalog_publish", [execution, path, ["raw", value, []]]);
  return harness.reply("a", id)[2] as number;
}

function reads(harness: Harness, id: number, execution: string, path: string) {
  harness.call("a", id, "catalog_get", [execution, path, null]);
  return harness.reply("a", id)[2]?.number ?? null;
}

test("a select parked on a catalog path is answered by a publish, after losing memory", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const watcher = harness.submit(workspace).executionId as string;
  const writer = harness.submit(workspace).executionId as string;
  harness.call("a", 1, "select", [[{ type: "catalog", path: "models/m" }], watcher, null, false]);
  assert.equal(harness.reply("a", 1), undefined);

  harness.restart();
  assert.equal(publishes(harness, 2, writer, "models/m", "v1"), 1);
  assert.deepEqual(harness.reply("a", 1)[2], { winner: 0, status: "ok", value: ["raw", 1, []] });

  const handle = { type: "catalog", path: "models/m", number: 1 };
  harness.call("a", 3, "select", [[handle], watcher, null, false]);
  harness.restart();
  assert.equal(publishes(harness, 4, writer, "models/m", "v1"), 1, "the same value is no version");
  assert.equal(harness.reply("a", 3), undefined);
  harness.restart();
  assert.equal(publishes(harness, 5, writer, "models/m", "v2"), 2);
  assert.deepEqual(harness.reply("a", 3)[2].value, ["raw", 2, []]);

  // What each answer handed back is recorded as read.
  const dependencies = harness.execution(workspace, watcher).dependencies;
  assert.deepEqual(Object.keys(dependencies).sort(), ["models/m@1", "models/m@2"]);
  assert.equal(dependencies["models/m@2"].version.publishedBy, writer);
});

test("a successor held by a catalog wait is released by a publish, after losing memory", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const watcher = harness.submit(workspace).executionId as string;
  const [run] = watcher.split(":");
  harness.message("a", "suspend", [watcher, null, { path: "models/m" }]);
  harness.message("a", "notify_terminated", [[watcher]]);
  const writer = harness.submit(workspace).executionId as string;
  assert.equal(harness.executes("a").at(-1), writer);

  harness.restart();
  publishes(harness, 1, writer, "models/m", "v1");
  // Released with a fresh snapshot, so it sees what released it.
  const second = harness.executes("a").at(-1)!;
  assert.equal(second, `${run}:1:2`);
  assert.equal(reads(harness, 2, second, "models/m"), 1);

  // A wait from here is for what follows @1.
  harness.message("a", "suspend", [second, null, { path: "models/m" }]);
  harness.message("a", "notify_terminated", [[second]]);
  const third = `${run}:1:3`;
  assert.deepEqual(harness.get(`workspaces/${workspace}/queue`)[third].dependencies, [
    { type: "catalog", path: "models/m", number: 1 },
  ]);
  harness.restart();
  assert.ok(!harness.executes("a").includes(third));
  publishes(harness, 3, writer, "models/m", "v2");
  assert.equal(harness.executes("a").at(-1), third);
  assert.equal(reads(harness, 4, third, "models/m"), 2);
});

test("an execution reads the catalog as it was when it was assigned, and its run's writes", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const writer = harness.submit(workspace).executionId as string;
  publishes(harness, 1, writer, "models/m", "v1");
  const reader = harness.submit(workspace).executionId as string;
  publishes(harness, 2, writer, "models/m", "v2");

  harness.restart();
  assert.equal(reads(harness, 3, reader, "models/m"), 1);
  assert.equal(reads(harness, 4, writer, "models/m"), 2);
  publishes(harness, 5, reader, "models/m", "v3");
  assert.equal(reads(harness, 6, reader, "models/m"), 3);
});

// Access

const SECURE = { secret: "engine-secret", project: "p1" };

// A request made with a token, as a client would make it.
function as(harness: Harness, token: string, method: string, path: string, body?: unknown) {
  const reply = harness.engine.http({
    method,
    path,
    query: {},
    headers: { authorization: `Bearer ${token}`, host: "p1.localhost:7777" },
    body: body === undefined ? "" : JSON.stringify(body),
  });
  return { status: reply.status, body: reply.body ? JSON.parse(reply.body) : null };
}

function secured() {
  const harness = new Harness(true, SECURE);
  const post = (name: string, body: unknown) =>
    as(harness, "super-token", "POST", `/api/${name}`, body).body;
  const staging = post("create_workspace", { name: "staging" }).id as string;
  const production = post("create_workspace", { name: "production" }).id as string;
  return { harness, post, staging, production };
}

test("a session says who asked for it, across losing memory, and a pool's worker's is nobody's", () => {
  const harness = new Harness(true, { ...SECURE, launcherTypes: ["process"] });
  const post = (token: string, name: string, body: unknown) =>
    as(harness, token, "POST", `/api/${name}`, body).body;
  const workspace = post("super-token", "create_workspace", { name: "staging" }).id as string;
  const { token, externalId } = post("super-token", "create_token", { name: "ci" });
  const sessions = () =>
    as(harness, "super-token", "GET", `/topics/workspaces/${workspace}/sessions`).body;
  const created = (name: string) =>
    (post(name, "create_session", { workspaceId: workspace }).sessionId as string).split(".")[0]!;

  const mine = created(token);
  // The super token is nobody in particular.
  const anyones = created("super-token");
  assert.deepEqual(sessions()[mine].createdBy, { type: "token", externalId });
  assert.equal(sessions()[anyones].createdBy, null);
  harness.restart();
  assert.deepEqual(sessions()[mine].createdBy, { type: "token", externalId });

  // A pool's worker is launched for what the token submits, but it's the
  // engine's own, not the token's.
  post(token, "create_pool", {
    workspaceId: workspace,
    poolName: "p",
    pool: { modules: ["test"], launcher: { type: "process", directory: "/tmp" } },
  });
  post(token, "submit_workflow", { workspaceId: workspace, module: "test", target: "ok", arguments: [] });
  assert.equal(harness.launcherCalls.filter((call) => call.type === "launch").length, 1);
  const launched = Object.entries(sessions() as Record<string, any>).filter(
    ([id]) => id !== mine && id !== anyones,
  );
  assert.equal(launched.length, 1);
  assert.equal(launched[0]![1].poolName, "p");
  assert.equal(launched[0]![1].createdBy, null);
});

test("a token's grant limits the topics it can read, across losing memory", () => {
  const { harness, post, staging, production } = secured();
  const { token } = post("create_token", { name: "ci", workspaces: ["staging"] });
  const get = (path: string) => as(harness, token, "GET", `/topics/${path}`);

  assert.equal(get(`workspaces/${staging}/queue`).status, 200);
  assert.equal(get(`workspaces/${production}/queue`).status, 403);
  assert.equal(get(`workspaces/${production}/sessions`).status, 403);
  assert.deepEqual(Object.keys(get("workspaces").body), [staging]);
  // Through the API too.
  const submit = (workspaceId: string) =>
    as(harness, token, "POST", "/api/submit_workflow", {
      workspaceId,
      module: "test",
      target: "ok",
      arguments: [],
    }).status;
  assert.equal(submit(staging), 200);
  assert.equal(submit(production), 403);

  // Over a socket, whose grant is kept with it.
  const protocol = `bearer.${Buffer.from(token).toString("base64url")}, v1`;
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/topics",
    query: {},
    headers: { "sec-websocket-protocol": protocol },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set("t", upgrade.attachment);
  harness.engine.opened("t", upgrade.attachment);
  const frames = (channel: number) =>
    harness.sent.filter((s) => s.conn === "t" && s.frame[1] === channel).map((s) => s.frame);
  harness.engine.message("t", JSON.stringify([2, 1, `workspaces/${production}/queue`]));
  assert.deepEqual(frames(1), [[0, 1, "forbidden"]]);
  harness.engine.message("t", JSON.stringify([2, 2, "workspaces"]));
  assert.deepEqual(Object.keys(frames(2)[0][2]), [staging]);

  harness.restart();
  harness.engine.message("t", JSON.stringify([2, 3, `workspaces/${production}/queue`]));
  assert.deepEqual(frames(3), [[0, 3, "forbidden"]]);
  // A workspace it can't see is left out of what it's sent.
  post("create_workspace", { name: "other" });
  const shown = frames(2).at(-1)!;
  assert.deepEqual(shown[0] === 2 ? Object.keys(shown[2]) : shown[2], [staging]);
});

test("a service token works until it's revoked, across losing memory", () => {
  const { harness, post } = secured();
  const created = post("create_token", { name: "deploy" });
  assert.match(created.token, /^cflx_[0-9a-f]{40}$/);
  const discover = () => as(harness, created.token, "GET", "/api/discover");
  assert.deepEqual(discover().body.access, { workspaces: ["*"] });
  harness.restart();
  assert.equal(discover().status, 200);
  // A token for another project isn't even looked up.
  const other = new Harness(true, { ...SECURE, project: "p2" });
  assert.equal(as(other, created.token, "GET", "/api/discover").status, 401);

  const { token: child } = as(harness, created.token, "POST", "/api/create_token", {
    workspaces: ["staging"],
  }).body;
  assert.deepEqual(as(harness, child, "GET", "/api/discover").body.access.workspaces, [
    "staging",
  ]);
  const wider = as(harness, child, "POST", "/api/create_token", { workspaces: ["*"] });
  assert.equal(wider.status, 403);
  const revoked = as(harness, "super-token", "POST", "/api/revoke_token", {
    externalId: created.externalId,
  });
  assert.equal(revoked.status, 204);
  assert.equal(discover().status, 401);
  assert.equal(Object.keys(as(harness, "super-token", "GET", "/topics/tokens").body).length, 1);
});

test("a secret is stored as AES-GCM under a key derived from the engine's secret", async () => {
  const { createDecipheriv, hkdfSync } = await import("node:crypto");
  const { harness, post } = secured();
  const set = post("set_secret", {
    name: "api-key",
    workspaces: ["*", "staging"],
    value: "s3cr3t",
  });
  assert.deepEqual(set.secrets, [
    { workspaces: "*", version: 1 },
    { workspaces: "staging", version: 1 },
  ]);
  post("set_secret", { name: "api-key", workspaces: ["staging"], value: "rotated" });

  const rows = harness.sql.all<{
    scope: string;
    version: number;
    nonce: Uint8Array;
    ciphertext: Uint8Array;
  }>(
    `SELECT scope, version, nonce, ciphertext FROM secret_versions
     WHERE ciphertext IS NOT NULL ORDER BY scope`,
  );
  const key = Buffer.from(hkdfSync("sha256", "engine-secret", "coflux-secrets", "aes-256-gcm", 32));
  const plain = rows.map((row) => {
    const sealed = Buffer.from(row.ciphertext);
    assert.ok(!sealed.toString().includes("s3cr3t"));
    const decipher = createDecipheriv("aes-256-gcm", key, Buffer.from(row.nonce));
    decipher.setAAD(Buffer.from(`coflux\nsecret\np1\n${row.scope}\napi-key\n${row.version}`));
    decipher.setAuthTag(sealed.subarray(-16));
    return Buffer.concat([decipher.update(sealed.subarray(0, -16)), decipher.final()]).toString();
  });
  assert.deepEqual(plain, ["s3cr3t", "rotated"]);

  const listed = as(harness, "super-token", "GET", "/topics/secrets").body;
  assert.equal(listed["api-key@staging"].version, 2);
  assert.ok(!JSON.stringify(listed).includes("s3cr3t"));
});

// JWTs as Studio signs them.
async function studio() {
  const { generateKeyPairSync, sign } = await import("node:crypto");
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const x = publicKey.export({ format: "jwk" }).x!;
  const jwks = JSON.stringify({ keys: [{ kty: "OKP", crv: "Ed25519", kid: "k1", x }] });
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const mint = (claims: object, kid = "k1") => {
    const signed = `${encode({ alg: "EdDSA", typ: "JWT", kid })}.${encode({
      iss: "https://studio.test",
      sub: "user-1",
      aud: "team-1:p1.localhost:7777",
      exp: 2_000,
      ...claims,
    })}`;
    return `${signed}.${sign(null, Buffer.from(signed), privateKey).toString("base64url")}`;
  };
  return { jwks, mint };
}

test("Studio's keys are fetched through the host, and kept across losing memory", async () => {
  const { jwks, mint } = await studio();
  const harness = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  const url = "https://studio.test/.well-known/jwks.json";
  const request = (token: string) => ({
    method: "GET",
    path: "/api/discover",
    query: {},
    headers: { authorization: `Bearer ${token}`, host: "p1.localhost:7777" },
    body: "",
  });
  const token = mint({ workspaces: ["staging"] });
  assert.deepEqual(harness.engine.prefetch(request(token)), [{ type: "url", url }]);
  assert.equal(harness.engine.http(request(token)).status, 401, "not until they're fetched");
  harness.engine.fetched(url, 200, jwks);
  assert.deepEqual(harness.engine.prefetch(request(token)), []);
  assert.deepEqual(JSON.parse(harness.engine.http(request(token)).body!).access, {
    workspaces: ["staging"],
  });

  harness.restart();
  assert.deepEqual(harness.engine.prefetch(request(token)), []);
  assert.equal(harness.engine.http(request(token)).status, 200);

  // Each claim is checked, and so is the signature.
  for (const claims of [
    { exp: 999 },
    { iss: "https://evil.test" },
    { aud: "team-2:p1.localhost:7777" },
    { aud: "team-1:p2.localhost:7777" },
  ]) {
    assert.equal(harness.engine.http(request(mint(claims))).status, 401, JSON.stringify(claims));
  }
  const [header, payload] = token.split(".");
  const altered = Buffer.from(JSON.stringify({ sub: "user-1", workspaces: ["*"] })).toString(
    "base64url",
  );
  assert.notEqual(payload, altered);
  const forged = `${header}.${altered}.${token.split(".")[2]}`;
  assert.equal(harness.engine.http(request(forged)).status, 401);

  // An unknown key is looked for again, but not straight away again.
  const rotated = mint({}, "k2");
  assert.deepEqual(harness.engine.prefetch(request(rotated)), [{ type: "url", url }]);
  harness.engine.fetched(url, 500, "");
  assert.deepEqual(harness.engine.prefetch(request(rotated)), []);
  harness.now += 1_000;
  assert.deepEqual(harness.engine.prefetch(request(rotated)), [{ type: "url", url }]);
  // What's held still works after a failed fetch.
  assert.equal(harness.engine.http(request(token)).status, 200);
});

test("a Studio token for the host alone is only taken by an engine set to take them", async () => {
  const { jwks, mint } = await studio();
  const url = "https://studio.test/.well-known/jwks.json";
  const status = (harness: Harness, token: string, host = "p1.localhost:7777") => {
    const request = {
      method: "GET",
      path: "/api/discover",
      query: {},
      headers: { authorization: `Bearer ${token}`, host },
      body: "",
    };
    if (harness.engine.prefetch(request).length > 0) harness.engine.fetched(url, 200, jwks);
    return harness.engine.http(request).status;
  };
  const alone = mint({ aud: "p1.localhost:7777" });
  const withTeam = mint({});

  // With no teams to go by, the host is all there is to match.
  const hosted = new Harness(true, { ...SECURE, studioUrl: "https://studio.test", studioHost: true });
  assert.equal(status(hosted, alone), 200);
  assert.equal(status(hosted, withTeam), 401, "whatever team it names");
  assert.equal(status(hosted, mint({ aud: "p2.localhost:7777" })), 401);
  assert.equal(status(hosted, alone, "p2.localhost:7777"), 401, "sent to another host");
  assert.equal(status(hosted, mint({ aud: "p1.localhost:7777", exp: 999 })), 401);

  // An engine that goes by teams doesn't take one.
  const teams = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  assert.equal(status(teams, withTeam), 200);
  assert.equal(status(teams, alone), 401);
  // Not even where the host could be read as a team and a host.
  assert.equal(status(teams, mint({ aud: "team-1:7777" }), "team-1:7777"), 401);
});

test("who did something is recorded with it", () => {
  const { harness, post, staging } = secured();
  const { token, externalId } = post("create_token", { name: "ci" });
  const who = { type: "token", externalId };
  const call = (name: string, body: object) =>
    as(harness, token, "POST", `/api/${name}`, body).body;

  const { runId, executionId } = call("submit_workflow", {
    workspaceId: staging,
    module: "test",
    target: "ok",
    arguments: [],
  });
  const topic = () =>
    as(harness, token, "GET", `/topics/workspaces/${staging}/runs/${runId}`).body;
  assert.deepEqual(topic().createdBy, who);
  call("cancel_execution", { workspaceId: staging, executionId });
  assert.deepEqual(topic().steps[`${runId}:1`].executions["1"].result.createdBy, who);
  call("rerun_step", { workspaceId: staging, stepId: `${runId}:1` });
  assert.deepEqual(topic().steps[`${runId}:1`].executions["2"].createdBy, who);

  call("publish_catalog", { workspaceId: staging, path: "a/b", argument: ["json", "1"] });
  const catalog = as(harness, token, "GET", `/topics/workspaces/${staging}/catalog`).body;
  assert.deepEqual(catalog["a/b"].createdBy, who);

  const workflow = as(harness, token, "GET", `/topics/workspaces/${staging}/workflows/test/ok`);
  assert.deepEqual(workflow.body.runs[runId].createdBy, who);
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

// Cold storage

function coldSetup(extra: Partial<EngineConfig> = {}) {
  const harness = new Harness(false, { superTokenHash: sha256("super-token"), ...extra });
  const { id } = harness.post("create_workspace", { name: "default" });
  return { harness, workspace: id as string };
}

const HISTORY = [
  "steps",
  "executions",
  "execution_dependencies",
  "execution_waits",
  "inputs",
  "streams",
  "stream_items",
  "stream_subscriptions",
];

// How many rows of a run's history are hot.
function historyRows(harness: Harness, run: string): number {
  const { id } = harness.sql.get<{ id: number }>("SELECT id FROM runs WHERE external_id = ?", run)!;
  return HISTORY.reduce(
    (total, table) =>
      total +
      harness.sql.get<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table} WHERE run_id = ?`, id)!.n,
    0,
  );
}

const coldState = (harness: Harness, run: string) => ({
  ...harness.sql.get<{ archiving: string | null; archived: string | null }>(
    "SELECT archiving, archived FROM runs WHERE external_id = ?",
    run,
  )!,
});

// A finished run with a bit of everything: a child it waited on, a question
// that was answered, and a stream that was closed.
function finishedRun(harness: Harness, workspace: string) {
  harness.worker("a", workspace, ["ok", "child"]);
  const root = harness.submit(workspace).executionId as string;
  const run = root.split(":")[0]!;
  const child = harness.child("a", 1, root, "child", [["raw", 1, []]]);
  harness.finish("a", child, 42);
  harness.call("a", 2, "select", [[{ type: "execution", id: child }], root, null, false, false]);
  harness.call("a", 3, "submit_input", [root, "Name?", {}, null, null, null, null, null, null]);
  const input = harness.reply("a", 3)[2] as string;
  harness.post("respond_input", { inputId: input, value: "Alice" });
  harness.call("a", 4, "stream_register", [root, 0, null]);
  const stream = harness.reply("a", 4)[2].id as string;
  harness.message("a", "stream_append", [root, 0, 0, ["raw", "x", []]]);
  harness.message("a", "stream_append", [root, 0, 1, ["raw", "y", []]]);
  harness.message("a", "stream_close", [root, 0, null]);
  harness.finish("a", root, "done");
  return { root, run, child, input, stream };
}

test("an archived run's topics are what they were, served from its bundle", () => {
  const { harness, workspace } = coldSetup();
  const { run, child, input, stream } = finishedRun(harness, workspace);
  const paths = [
    `workspaces/${workspace}/runs/${run}`,
    `workspaces/${workspace}/runs/${run}/steps`,
    `workspaces/${workspace}/runs/${run}/executions/${child}`,
    `streams/${stream}`,
    `inputs/${input}`,
    `workspaces/${workspace}/workflows/test/ok`,
  ];
  const before = paths.map((path) => harness.get(path));
  assert.ok(before.every((value) => value !== undefined));
  const asked = harness.post("get_input", { inputId: input });
  assert.ok(historyRows(harness, run) > 0);

  harness.rotate();
  assert.deepEqual(harness.puts.map((p) => p.key), [run]);
  assert.ok(coldState(harness, run).archiving, "noted while it's being put");
  harness.settle();
  assert.equal(historyRows(harness, run), 0);
  assert.equal(coldState(harness, run).archiving, null);
  assert.ok(coldState(harness, run).archived);

  // Without the bundle in memory, as after a restart: the host fetches it first.
  harness.restart();
  assert.deepEqual(paths.map((path) => harness.get(path)), before);
  assert.deepEqual(harness.post("get_input", { inputId: input }), asked);
  assert.equal(historyRows(harness, run), 0, "reading doesn't bring it back");

  // A subscription waits for the bundle.
  harness.restart();
  const subscribed = harness.subscribe("t", 1, paths[0]!);
  assert.equal(subscribed(), undefined);
  assert.deepEqual(harness.gets, [run]);
  harness.settle();
  assert.deepEqual(subscribed(), before[0]);
});

test("a re-run brings an archived run back, under the same id", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  const id = () =>
    harness.sql.get<{ id: number }>("SELECT id FROM runs WHERE external_id = ?", run)!.id;
  const before = id();
  const rows = historyRows(harness, run);
  harness.rotate();
  harness.settle();
  harness.restart();

  const stepId = child.split(":").slice(0, 2).join(":");
  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 2);
  assert.equal(id(), before);
  assert.equal(coldState(harness, run).archived, null);
  assert.equal(historyRows(harness, run), rows + 1, "everything, and the new attempt");
  assert.ok(harness.executes("a").includes(`${stepId}:2`));
  const topic = harness.get(`workspaces/${workspace}/runs/${run}/steps`);
  assert.deepEqual(Object.keys(topic.steps[stepId].attempts), ["1", "2"]);
});

test("a worker naming an archived run is held until it's fetched, and kept in order", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  const [other] = root.split(":");
  harness.call("a", 10, "select", [[{ type: "execution", id: child }], root, null, false, false]);
  harness.message("a", "put_result", [root, ["raw", 7, []]]);
  assert.equal(harness.reply("a", 10), undefined);
  assert.deepEqual(harness.gets, [run]);
  assert.equal(harness.run(workspace, other!).result, null, "what came after waits too");

  harness.settle();
  assert.deepEqual(harness.reply("a", 10)[2], {
    winner: 0,
    status: "ok",
    value: ["raw", 42, []],
  });
  assert.equal(harness.run(workspace, other!).result.value.data, 7);
  assert.ok(coldState(harness, run).archived, "read from the bundle, not brought back");
  assert.equal(historyRows(harness, run), 0);
  assert.deepEqual(harness.closes, []);

  // Cancelling would change it, so that brings it back.
  harness.call("a", 11, "cancel", [[{ type: "execution", id: child }], root]);
  assert.ok(harness.reply("a", 11));
  assert.equal(coldState(harness, run).archived, null);
});

test("a value's data is never taken for a reference to an archived run", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  const [other] = root.split(":");
  harness.message("a", "put_result", [root, ["raw", { id: child, input: `${run}/i1` }, []]]);
  harness.call("a", 5, "submit", [
    "test", "child", "task", [["raw", child, []]], root, null, [0], null, null, null, 0, null,
  ]);
  assert.deepEqual(harness.gets, [], "nothing fetched");
  assert.ok(harness.reply("a", 5), "nothing held");
  assert.deepEqual(harness.run(workspace, other!).result.value.data, { id: child, input: `${run}/i1` });
  assert.ok(coldState(harness, run).archived);
  assert.equal(historyRows(harness, run), 0);
});

test("waiting for an archived execution reads its outcome, and holds nothing back", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 5, "submit", [
    "test", "child", "task", [["raw", { type: "ref", index: 0 }, [["execution", child, "test", "child"]]]],
    root, null, [0], null, null, null, 0, null,
  ]);
  assert.equal(harness.reply("a", 5), undefined, "held for the bundle");
  assert.deepEqual(harness.gets, [run]);
  harness.settle();
  const waiting = harness.reply("a", 5)[2][0] as string;
  assert.ok(harness.executes("a").includes(waiting), "not gated: it's settled");
  const dependencies = harness.execution(workspace, waiting).dependencies;
  assert.deepEqual(dependencies[child], {
    type: "result",
    execution: { executionId: child, module: "test", target: "child" },
    pending: false,
  });
  assert.ok(coldState(harness, run).archived);
  assert.equal(historyRows(harness, run), 0);
});

test("waiting on an archived run's open input brings it back, and an answered one doesn't", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace, ["ok"]);
  const asker = harness.submit(workspace).executionId as string;
  const [run] = asker.split(":");
  harness.call("a", 1, "submit_input", [asker, "A?", {}, null, null, null, null, null, null]);
  const answered = harness.reply("a", 1)[2] as string;
  harness.call("a", 2, "submit_input", [asker, "B?", {}, null, null, null, null, null, null]);
  const open = harness.reply("a", 2)[2] as string;
  harness.post("respond_input", { inputId: answered, value: "yes" });
  harness.finish("a", asker);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 3, "select", [[{ type: "input", id: answered }], root, null, false, false]);
  harness.settle();
  assert.deepEqual(harness.reply("a", 3)[2], { winner: 0, status: "ok", value: ["raw", "yes", []] });
  assert.ok(coldState(harness, run!).archived);

  harness.call("a", 4, "select", [[{ type: "input", id: open }], root, null, false, false]);
  assert.equal(harness.reply("a", 4), undefined);
  assert.equal(coldState(harness, run!).archived, null);
  harness.post("respond_input", { inputId: open, value: "no" });
  assert.deepEqual(harness.reply("a", 4)[2], { winner: 0, status: "ok", value: ["raw", "no", []] });
});

test("a worker's held messages lost with memory get its connection closed", () => {
  const { harness, workspace } = coldSetup();
  const { child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();
  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 10, "select", [[{ type: "execution", id: child }], root, null, false, false]);
  assert.equal(harness.reply("a", 10), undefined);

  harness.restart();
  assert.deepEqual(harness.closes, [{ conn: "a", reason: "messages_lost" }]);
  harness.settle();
  assert.equal(harness.reply("a", 10), undefined);
});

test("archiving survives losing memory between its two steps, and a lost put is made again", () => {
  const { harness, workspace } = coldSetup();
  const { run } = finishedRun(harness, workspace);
  harness.rotate();
  harness.restart();
  harness.settle();
  assert.ok(coldState(harness, run).archived);
  assert.equal(historyRows(harness, run), 0);

  const second = harness.submit(workspace).executionId as string;
  harness.finish("a", second);
  const [again] = second.split(":");
  harness.rotate();
  harness.puts = [];
  harness.restart();
  assert.ok(coldState(harness, again!).archiving, "left noted, and hot");
  assert.ok(historyRows(harness, again!) > 0);
  harness.rotate();
  assert.deepEqual(harness.puts.map((p) => p.key), [again]);
  harness.settle();
  assert.ok(coldState(harness, again!).archived);
});

test("a run that changes while it's being put stays hot, as does one whose put fails", () => {
  const { harness, workspace } = coldSetup();
  const { run } = finishedRun(harness, workspace);
  const rows = historyRows(harness, run);
  harness.rotate();
  // Settled again by the time the put is confirmed, but not as it was put.
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:1` });
  harness.finish("a", `${run}:1:2`);
  harness.settle();
  assert.deepEqual(coldState(harness, run), { archiving: null, archived: null });
  assert.equal(historyRows(harness, run), rows + 1);

  harness.rotate();
  const [put] = harness.puts.splice(0);
  assert.equal(put!.key, run);
  harness.engine.coldStored(put!.key, false);
  assert.deepEqual(coldState(harness, run), { archiving: null, archived: null });
  assert.ok(historyRows(harness, run) > 0);
});

test("a run something live still reads from isn't archived", () => {
  const { harness, workspace } = coldSetup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", 0, []]]);
  harness.message("a", "stream_append", [producer, 0, 1, ["raw", 1, []]]);
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.finish("a", producer);
  harness.message("a", "stream_subscribe", [7, consumer, stream, 0, null, 1]);

  harness.rotate();
  assert.deepEqual(harness.puts, [], "the producer's run has a reader, the consumer's is running");
  harness.finish("a", consumer);
  harness.rotate();
  assert.equal(harness.puts.length, 2);
});

test("passing the size threshold archives old settled runs, across losing memory", () => {
  const { harness, workspace } = coldSetup({ archiveThreshold: 0 });
  harness.worker("a", workspace);
  const first = harness.submit(workspace).executionId as string;
  harness.finish("a", first);
  const [run] = first.split(":");
  harness.advance(60_000, { hibernating: true });
  assert.equal(harness.puts.length, 0, "too new");

  harness.now += 25 * 60 * 60 * 1000;
  harness.submit(workspace);
  assert.equal(harness.wakeAt, harness.now, "a pass is due");
  harness.advance(1, { hibernating: true });
  assert.deepEqual(harness.puts.map((p) => p.key), [run], "only the old settled one");
  harness.restart();
  harness.settle();
  assert.ok(coldState(harness, run!).archived);
  harness.advance(60_000, { hibernating: true });
  assert.equal(harness.wakeAt, null, "and then nothing more to do");
  assert.deepEqual(harness.puts, []);
});

test("under the size threshold, nothing is archived or timed", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  harness.finish("a", harness.submit(workspace).executionId as string);
  harness.now += 25 * 60 * 60 * 1000;
  harness.finish("a", harness.submit(workspace).executionId as string);
  assert.equal(harness.wakeAt, null);
  assert.deepEqual(harness.puts, []);
});

// Runs each wake until there's nothing left, losing memory before each, as a
// host that unloads between timers would. What each wake put, by count.
function wakesUntilDone(harness: Harness): number[] {
  const batches: number[] = [];
  for (let wakes = 0; harness.wakeAt !== null; wakes++) {
    assert.ok(wakes < 100, "it finishes");
    harness.now = Math.max(harness.now, harness.wakeAt);
    harness.wakeAt = null;
    harness.restart();
    harness.engine.wake();
    batches.push(harness.puts.length);
    harness.settle();
  }
  return batches;
}

test("a forced pass is done in batches, by the timer, across losing memory", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  const runs: string[] = [];
  for (let i = 0; i < 120; i++) {
    const id = harness.submit(workspace).executionId as string;
    harness.finish("a", id);
    runs.push(id.split(":")[0]!);
  }
  harness.rotate();
  assert.equal(harness.puts.length, 50, "the first batch, before rotate_epoch returns");
  harness.settle();
  assert.equal(harness.wakeAt, harness.now, "and the rest straight after");
  // A wake after losing memory may find the last batch already done.
  assert.deepEqual(wakesUntilDone(harness).filter((n) => n > 0), [50, 20]);
  assert.ok(runs.every((run) => coldState(harness, run).archived));
});

test("a forced pass examines a bounded number of runs at a time, each once", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  // Unfinished, with nothing to run them.
  for (let i = 0; i < 450; i++) harness.submit(workspace, "nobody");
  const settledRuns: string[] = [];
  for (let i = 0; i < 10; i++) {
    const id = harness.submit(workspace).executionId as string;
    harness.finish("a", id);
    settledRuns.push(id.split(":")[0]!);
  }
  // Newer than the pass, so not in it.
  harness.rotate();
  assert.equal(harness.puts.length, 0, "200 unsettled runs examined, and nothing more");
  const later = harness.submit(workspace).executionId as string;
  harness.finish("a", later);
  const batches = wakesUntilDone(harness);
  assert.deepEqual(batches.slice(0, 2), [0, 10], "200, then 50 more and the 10 settled");
  assert.ok(batches.length <= 3, "the unsettled ones aren't gone over again");
  assert.ok(settledRuns.every((run) => coldState(harness, run).archived));
  assert.equal(coldState(harness, later.split(":")[0]!).archived, null);
  assert.equal(harness.wakeAt, null);
});

test("the telemetry grant is a token's workspaces, by id, and what a socket opened with it is closed by", () => {
  const { harness, post, staging, production } = secured();
  const grant = (token: string | null) => harness.engine.telemetryGrant(token, "p1.localhost:7777");
  const { token, externalId } = post("create_token", { name: "ci", workspaces: ["staging"] });
  const { sessionId } = post("create_session", { workspaceId: production });
  const lasting = { expiresAt: null, token: null };

  assert.deepEqual(grant("super-token"), { workspaces: "*", ...lasting });
  assert.deepEqual(grant(token), { workspaces: [staging], expiresAt: null, token: externalId });
  assert.deepEqual(grant(sessionId), { workspaces: [production], ...lasting });
  assert.equal(grant(null), null);
  assert.equal(grant("wrong"), null);
  harness.restart();
  assert.deepEqual(grant(sessionId), { workspaces: [production], ...lasting }, "after losing memory");

  // The host is told of a revoked token, for the sockets it holds itself.
  assert.deepEqual(harness.revokes, []);
  post("revoke_token", { externalId });
  assert.deepEqual(harness.revokes, [externalId]);
  assert.equal(grant(token), null);
});

// Launchers. The harness keeps launches, polls and stops for the test to
// answer as a host would, or not at all, as a host that's lost them wouldn't.

function fleet(pool: Record<string, unknown> = {}) {
  const harness = new Harness(false, { launcherTypes: ["process"] });
  const { id: workspace } = harness.post("create_workspace", { name: "default" });
  const reply = harness.http({
    method: "POST",
    path: "/api/create_pool",
    query: {},
    headers: {},
    body: JSON.stringify({
      workspaceId: workspace,
      poolName: "p",
      pool: { modules: ["test"], launcher: { type: "process", directory: "/tmp" }, ...pool },
    }),
  });
  assert.equal(reply.status, 204, reply.body ?? "");
  return { harness, workspace: workspace as string };
}

// Takes the calls of one kind the engine has made of its launchers.
function calls(harness: Harness, type: "launch" | "poll" | "stop"): any[] {
  const found = harness.launcherCalls.filter((c) => c.type === type);
  harness.launcherCalls = harness.launcherCalls.filter((c) => c.type !== type);
  return found;
}

// What a launched worker does: connects with the session it was given, and
// says what it can run, one thing at a time.
function connectLaunched(harness: Harness, conn: string, workspace: string, launch: any): void {
  const token = Buffer.from(launch.env.COFLUX_SESSION).toString("base64url");
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/worker",
    query: { workspaceId: workspace },
    headers: { "sec-websocket-protocol": `session.${token}, v1` },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set(conn, upgrade.attachment);
  harness.engine.opened(conn, upgrade.attachment);
  harness.message(conn, "declare_targets", [{ test: { workflow: ["ok"] } }, 1]);
}

const poolWorkers = (harness: Harness, workspace: string): any[] =>
  Object.values(harness.get(`workspaces/${workspace}/pools/p`).workers);

const sentTo = (harness: Harness, conn: string, command: string) =>
  harness.sent.filter(
    (s) => s.conn === conn && s.frame[0] === 1 && s.frame[1].command === command,
  );

test("a pool launches for waiting work, which its worker takes once the launch has landed, across losing memory", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  assert.deepEqual(launch.args, ["test"]);
  assert.equal(launch.env.COFLUX_WORKSPACE, "default");
  assert.equal(launch.launcher.directory, "/tmp");
  harness.restart();
  harness.submit(workspace);
  assert.equal(calls(harness, "launch").length, 0, "one at a time, even after losing memory");
  connectLaunched(harness, "w", workspace, launch);
  assert.deepEqual(harness.executes("w"), [], "not before its launch has landed");
  harness.restart();
  assert.equal(harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } }), true);
  assert.deepEqual(harness.executes("w"), [executionId]);
  const [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.startedAt);
  assert.equal(worker.connected, true);
  assert.equal(worker.executions, 1);
});

test("a pool's engine host is what its workers connect to, and is accepted by its old name", () => {
  const { harness, workspace } = fleet({
    launcher: { type: "process", directory: "/tmp", serverHost: "old:7777", serverSecure: true },
  });
  const { launcher } = harness.get(`workspaces/${workspace}/pools/p`).pool;
  assert.equal(launcher.engineHost, "old:7777");
  assert.equal(launcher.engineSecure, true);
  assert.ok(!("serverHost" in launcher) && !("serverSecure" in launcher));
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  assert.equal(launch.env.COFLUX_HOST, "old:7777");
  assert.equal(launch.env.COFLUX_SECURE, "true");

  // In a patch, the new name wins over the old, and the old one can unset.
  const update = (launcherPatch: unknown) =>
    harness.post("update_pool", {
      workspaceId: workspace,
      poolName: "p",
      pool: { launcher: launcherPatch },
    });
  update({ engineHost: "new:7777", serverHost: "ignored:7777" });
  update({ serverSecure: null });
  const patched = harness.get(`workspaces/${workspace}/pools/p`).pool.launcher;
  assert.equal(patched.engineHost, "new:7777");
  assert.ok(!("engineSecure" in patched) && !("serverHost" in patched));
});

test("a pool stored with the old engine host names reads with the new ones", () => {
  const { harness, workspace } = fleet();
  harness.sql.run(
    "UPDATE pool_versions SET definition = ?",
    JSON.stringify({
      modules: ["test"],
      launcher: { type: "process", directory: "/tmp", serverHost: "stored:7777", serverSecure: false },
    }),
  );
  harness.restart();
  const expected = {
    type: "process",
    directory: "/tmp",
    engineHost: "stored:7777",
    engineSecure: false,
  };
  assert.deepEqual(harness.get(`workspaces/${workspace}/pools/p`).pool.launcher, expected);
  assert.deepEqual(harness.post("get_pools", { workspaceId: workspace }).p.launcher, expected);
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  assert.equal(launch.env.COFLUX_HOST, "stored:7777");
  assert.equal(launch.env.COFLUX_SECURE, "false");
});

test("an idle worker is asked to leave, then stopped through its launcher, with memory lost before every wake", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  connectLaunched(harness, "w", workspace, launch);
  // Its idle timeout runs from when it finished, not from when it was ready.
  harness.now += 10_000;
  harness.finish("w", executionId);
  harness.restart();
  harness.advance(4_999, { hibernating: true });
  assert.equal(sentTo(harness, "w", "stop").length, 0, "not idle for long enough");
  harness.advance(1, { hibernating: true });
  assert.equal(sentTo(harness, "w", "stop").length, 1, "asked over its connection");
  assert.equal(poolWorkers(harness, workspace)[0].state, "draining");
  harness.advance(29_999, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 0, "given its grace");
  harness.advance(1, { hibernating: true });
  const [stop] = calls(harness, "stop");
  assert.deepEqual(stop.data, { pid: 1 });
  harness.engine.stopped(launch.worker, { ok: true });
  harness.advance(60_000, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 0, "a stop that's been accepted isn't asked again");
  assert.equal(poolWorkers(harness, workspace)[0].stoppedAt, null, "asked isn't stopped");
  calls(harness, "poll");
  harness.restart();
  harness.disconnect("w");
  // Losing memory lost when it was last polled, so it's polled straight away.
  assert.equal(calls(harness, "poll").length, 1);
  harness.engine.polled(launch.worker, { status: "running" });
  harness.advance(5_000, { hibernating: true });
  assert.equal(calls(harness, "poll").length, 1, "a disconnected worker is polled every 5s");
  harness.engine.polled(launch.worker, { status: "exited", error: null, logs: null });
  const [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.deactivatedAt);
  assert.equal(worker.stoppedAt, worker.deactivatedAt);
  assert.equal(worker.error, null);
  assert.equal(sentTo(harness, "w", "stop").length, 1, "asked once");
  assert.equal(harness.wakeAt, null, "nothing left to watch");
});

test("a removed pool's topic goes on, with the pool null and its workers followed", () => {
  const { harness, workspace } = fleet();
  const path = `workspaces/${workspace}/pools/p`;
  assert.deepEqual(harness.get(`workspaces/${workspace}/pools/never`), { pool: null, workers: {} });
  const pool = harness.subscribe("t", 1, path);
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  connectLaunched(harness, "w", workspace, launch);
  harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool: null });
  assert.equal(pool().pool, null);
  harness.disconnect("w");
  const [worker] = Object.values(pool().workers) as any[];
  assert.equal(worker.connected, false);
  assert.deepEqual(pool(), harness.get(path));
});

test("a launch whose result never comes is given up on, and its work launched for again", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  calls(harness, "launch");
  harness.advance(599_999, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 0);
  harness.advance(1, { hibernating: true });
  const [replacement, worker] = poolWorkers(harness, workspace);
  assert.equal(worker.error, "launch_incomplete");
  assert.equal(replacement.deactivatedAt, null);
  assert.equal(calls(harness, "launch").length, 1, "launched again");
});

test("a demand pool launches for each waiting execution up to its maximum, and failures together back it off once", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand", maxWorkers: 2 });
  for (let i = 0; i < 3; i++) harness.submit(workspace);
  const launches = calls(harness, "launch");
  assert.equal(launches.length, 2);
  for (const launch of launches) {
    harness.engine.launched(launch.worker, { ok: false, error: "launch_server_error", detail: "Try again" });
  }
  assert.equal(calls(harness, "launch").length, 0, "backing off");
  harness.advance(4_999, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 0);
  harness.advance(1, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 2, "one backoff of 5s, where two would be 10s");
  const failed = poolWorkers(harness, workspace).filter((w) => w.startError === "launch_server_error");
  assert.deepEqual(failed.map((w) => w.logs), ["Try again", "Try again"]);
});

test("a throttled pool is held back briefly, rather than backing off", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  for (let i = 0; i < 2; i++) {
    const [launch] = calls(harness, "launch");
    harness.engine.launched(launch.worker, { ok: false, error: "launch_throttled" });
    harness.advance(4_999, { hibernating: true });
    assert.equal(calls(harness, "launch").length, 0, "held");
    harness.advance(1, { hibernating: true });
    harness.launcherCalls = harness.launcherCalls.filter((c) => c.type === "launch");
  }
  assert.equal(calls(harness, "launch").length, 1, "the second hold is as short as the first");
});

test("a worker takes no more than its pool allows, though memory is lost in between, then leaves", () => {
  const { harness, workspace } = fleet({ maxExecutions: 2, idleTimeoutMs: 60_000 });
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  harness.finish("w", first);
  harness.restart();
  const second = harness.submit(workspace).executionId as string;
  assert.deepEqual(harness.executes("w"), [first, second]);
  harness.restart();
  harness.submit(workspace);
  assert.deepEqual(harness.executes("w"), [first, second], "spent");
  harness.finish("w", second);
  assert.equal(sentTo(harness, "w", "stop").length, 1, "let go once done, whatever its idle timeout");
});

test("each change to a worker's state is kept, with why it was made", () => {
  const { harness, workspace } = fleet({ maxExecutions: 1, idleTimeoutMs: 60_000 });
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  const { externalId } = harness.sql.get<{ externalId: string }>(
    "SELECT external_id AS externalId FROM workers",
  )!;
  const change = (name: string) =>
    harness.post(name, { workspaceId: workspace, workerId: externalId });
  change("stop_worker");
  change("stop_worker");
  change("resume_worker");
  harness.restart();
  assert.equal(poolWorkers(harness, workspace)[0].state, "active");
  harness.finish("w", first);
  assert.equal(poolWorkers(harness, workspace)[0].state, "draining");
  assert.deepEqual(
    harness.sql
      .all<{ version: number; state: number; reason: string }>(
        "SELECT version, state, reason FROM worker_states",
      )
      .map((row) => [row.version, row.state, row.reason]),
    [
      [1, 2, "requested"],
      [2, 0, "requested"],
      [3, 2, "spent"],
    ],
  );
});

test("work sent to a worker that will be ended is capped to finish before then", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, {
    ok: true,
    data: {},
    launchedAt: harness.now,
    expiresAt: harness.now + 60_000,
  });
  harness.restart();
  connectLaunched(harness, "w", workspace, launch);
  const [execute] = sentTo(harness, "w", "execute");
  assert.equal(execute!.frame[1].params[0], executionId);
  assert.equal(execute!.frame[1].params[6], 50_000, "what's left of it, less a margin");
});

test("a worker that connects and never says what it can run is broken, and counts against its pool", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  const token = Buffer.from(launch.env.COFLUX_SESSION).toString("base64url");
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/worker",
    query: { workspaceId: workspace },
    headers: { "sec-websocket-protocol": `session.${token}, v1` },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set("w", upgrade.attachment);
  harness.engine.opened("w", upgrade.attachment);
  harness.advance(600_000, { hibernating: true });
  assert.equal(poolWorkers(harness, workspace)[0].deactivatedAt, null);
  harness.advance(1, { hibernating: true });
  assert.equal(poolWorkers(harness, workspace)[0].error, "no_targets");
  assert.ok(harness.closes.some((c) => c.conn === "w" && c.reason === "session_invalid"));
  assert.equal(calls(harness, "launch").length, 0, "backing off");
  harness.advance(5_000, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 1);
});

function searchFor(harness: Harness, workspace: string, query: string): any[] {
  const reply = harness.engine.http({
    method: "GET",
    path: "/api/search",
    query: { workspaceId: workspace, query },
    headers: {},
    body: "",
  });
  assert.equal(reply.status, 200, reply.body ?? "");
  return JSON.parse(reply.body!).matches;
}

test("search finds registered workflows and targets that have run, best first", () => {
  const { harness, workspace } = setup();
  harness.post("register_manifests", {
    workspaceId: workspace,
    manifests: {
      "examples.catalog": {
        train_churn_model: { parameters: [], waitFor: [], delayMs: 0 },
        churn_report: { parameters: [], waitFor: [], delayMs: 0 },
      },
    },
  });

  const churn = searchFor(harness, workspace, "churn");
  assert.deepEqual(
    churn.map((m) => `${m.type}:${m.module}/${m.name}`).sort(),
    ["workflow:examples.catalog/churn_report", "workflow:examples.catalog/train_churn_model"],
  );
  assert.equal(churn[0].run, null, "registered but never run");
  // Matching more of a word ranks higher: all of "train" against part of "churn".
  assert.equal(searchFor(harness, workspace, "train")[0].name, "train_churn_model");
  // A whole word matches the module and both its workflows equally. Ties keep the
  // order they're found in: a module's targets, then the module.
  assert.deepEqual(
    searchFor(harness, workspace, "examples").map((m) => [m.type, m.score]),
    [["workflow", 1], ["workflow", 1], ["module", 1]],
  );
  assert.deepEqual(searchFor(harness, workspace, "   "), []);
  assert.deepEqual(searchFor(harness, workspace, "nothing"), []);
});

test("a search result carries its target's latest execution", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace);
  let match = searchFor(harness, workspace, "ok")[0];
  assert.deepEqual(match.run, { runId, stepId: `${runId}:1`, stepNumber: 1, attempt: 1 });

  harness.finish("a", executionId);
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${runId}:1` });
  match = searchFor(harness, workspace, "ok")[0];
  assert.equal(match.run.attempt, 2);
});

// What an execution leaves behind when it ends

const attempts = (harness: Harness, execution: string) => {
  const [run, step] = execution.split(":");
  return harness.sql.get<{ count: number }>(
    `SELECT count(*) AS count FROM executions e JOIN runs r ON r.id = e.run_id
     WHERE r.external_id = ? AND e.step = ?`,
    run!,
    Number(step),
  )!.count;
};

test("a call parked by an execution goes when it ends, and its suspense can't start another attempt", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, 5_000, true, false]);
  harness.message("a", "notify_terminated", [[parent]]);
  const { count } = harness.sql.get<{ count: number }>(
    "SELECT count(*) AS count FROM parked_calls",
  )!;
  assert.equal(count, 0);
  harness.advance(5_000, { hibernating: true });
  assert.equal(attempts(harness, parent), 1);
});

test("a suspend from an execution that's already finished starts nothing", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);
  harness.post("cancel_execution", { workspaceId: workspace, executionId });
  harness.message("a", "suspend", [executionId, null]);
  assert.equal(attempts(harness, executionId), 1);
});

// Commands to a worker that isn't connected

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

// Running work after losing memory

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

// Pools

test("a deleted pool's worker is still polled and stopped through the launcher it was launched with", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  calls(harness, "poll");
  harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool: null });
  harness.restart();
  harness.advance(0);
  const polls = calls(harness, "poll");
  assert.equal(polls.length, 1);
  assert.equal(polls[0].launcher.directory, "/tmp");
  harness.advance(600_000, { hibernating: true });
  const worker = harness.sql.get<{ error: string | null }>("SELECT error FROM workers")!;
  assert.equal(worker.error, null);
  const stops = calls(harness, "stop");
  assert.ok(stops.length > 0, "a worker that never connected is stopped");
  assert.equal(stops[0].launcher.directory, "/tmp");
});

// Timers

test("a wake that fails still sets the timer again", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  harness.submit(workspace);
  harness.disconnect("a");
  const deadline = harness.wakeAt!;
  const run = harness.sql.run.bind(harness.sql);
  harness.sql.run = (sql, ...params) => {
    if (sql.includes("expired_at = ?")) throw new Error("disk full");
    return run(sql, ...params);
  };
  harness.now = deadline;
  harness.wakeAt = null;
  assert.throws(() => harness.engine.wake(), /disk full/);
  // Held back, rather than set for a time that's already due, and longer each time.
  assert.equal(harness.wakeAt, deadline + 1000);
  harness.now = deadline + 1000;
  assert.throws(() => harness.engine.wake(), /disk full/);
  assert.equal(harness.wakeAt, deadline + 3000);

  harness.sql.run = run;
  harness.now = deadline + 3000;
  harness.engine.wake();
  assert.equal(
    harness.sql.get<{ n: number }>("SELECT COUNT(*) AS n FROM sessions WHERE expired_at IS NULL")!.n,
    0,
  );
});

// Draining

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

// Streams

test("a closed stream's producer isn't remembered", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_ack", [consumer, 1, 0, -1]);
  const producers = (harness.engine as any).state.producers as Map<string, unknown>;
  assert.equal(producers.has(stream), false);
});

// Requests that are malformed, or reach past what they're allowed

// A request's status and body, for a body given as it's sent.
function request(harness: Harness, name: string, body: string) {
  const reply = harness.http({ method: "POST", path: `/api/${name}`, query: {}, headers: {}, body });
  return { status: reply.status, body: reply.body ? JSON.parse(reply.body) : null };
}

const WORKFLOW = { parameters: [], waitFor: [], delayMs: 0 };

test("a manifest is checked before it's kept, and a topic that fails doesn't fail the operation", () => {
  const { harness, workspace } = setup();
  const register = (manifests: unknown) =>
    request(harness, "register_manifests", JSON.stringify({ workspaceId: workspace, manifests }));
  for (const manifests of [
    undefined,
    null,
    [],
    { test: null },
    { test: { ok: null } },
    { test: { ok: { ...WORKFLOW, parameters: "x" } } },
    { test: { ok: { ...WORKFLOW, parameters: [{}] } } },
    { test: { ok: { ...WORKFLOW, delayMs: "5" } } },
    { test: { ok: { ...WORKFLOW, waitFor: ["a"] } } },
    { test: { ok: { ...WORKFLOW, cache: { params: "x" } } } },
    { test: { ok: { ...WORKFLOW, requires: { gpu: [{}] } } } },
    { "not a module": { ok: WORKFLOW } },
    { test: { "not-a-target": WORKFLOW } },
  ]) {
    assert.equal(register(manifests).status, 400, JSON.stringify(manifests));
  }
  assert.equal(register({ test: { ok: WORKFLOW } }).status, 204);

  // One that's somehow unreadable is contained to the topics that show it.
  harness.worker("a", workspace);
  const modules = harness.subscribe("t", 1, `workspaces/${workspace}/modules`);
  assert.ok(modules().test);
  harness.sql.run("UPDATE manifest_versions SET targets = 'null'");
  const { executionId } = harness.submit(workspace);
  assert.ok(executionId);
  assert.deepEqual(harness.executes("a"), [executionId]);
  assert.ok(harness.sent.some((s) => s.conn === "t" && s.frame[0] === 0 && s.frame[1] === 1));
  harness.finish("a", executionId);
  assert.ok(harness.submit(workspace).executionId);
});

test("a run's topics are only reached through its workspace, or one that inherits from it", () => {
  const { harness, post, staging, production } = secured();
  const dev = post("create_workspace", { name: "dev", baseId: production }).id as string;
  const { runId, executionId } = post("submit_workflow", {
    workspaceId: production,
    module: "test",
    target: "ok",
    arguments: [],
  });
  const paths = (workspace: string) => [
    `workspaces/${workspace}/runs/${runId}`,
    `workspaces/${workspace}/runs/${runId}/steps`,
    `workspaces/${workspace}/runs/${runId}/executions/${executionId}`,
    `workspaces/${workspace}/runs/${runId}/executions/${executionId}/groups/1`,
  ];
  const get = (token: string, path: string) => as(harness, token, "GET", `/topics/${path}`).status;
  for (const path of paths(dev).slice(0, 3)) assert.equal(get("super-token", path), 200, path);
  for (const path of paths(staging)) assert.equal(get("super-token", path), 404, path);

  // A grant has to cover where the run is, as well as where it's seen from.
  const { token: forStaging } = post("create_token", { workspaces: ["staging"] });
  const { token: forDev } = post("create_token", { workspaces: ["dev"] });
  for (const path of paths(staging)) assert.equal(get(forStaging, path), 404, path);
  for (const path of paths(dev)) assert.equal(get(forDev, path), 403, path);

  topicSocket(harness, "t", forDev);
  harness.engine.message("t", JSON.stringify([2, 1, paths(dev)[0]]));
  assert.deepEqual(harness.sent.filter((s) => s.conn === "t").map((s) => s.frame), [
    [0, 1, "forbidden"],
  ]);
});

test("an execution is only cancelled through a workspace that can see it, by a grant that covers it", () => {
  const { harness, post, staging, production } = secured();
  const dev = post("create_workspace", { name: "dev", baseId: production }).id as string;
  const { executionId } = post("submit_workflow", {
    workspaceId: production,
    module: "test",
    target: "ok",
    arguments: [],
  });
  const cancel = (token: string, workspaceId: string) =>
    as(harness, token, "POST", "/api/cancel_execution", { workspaceId, executionId }).status;
  const queued = () =>
    Object.keys(as(harness, "super-token", "GET", `/topics/workspaces/${production}/queue`).body);
  const { token: forDev } = post("create_token", { workspaces: ["dev"] });
  assert.equal(cancel("super-token", staging), 404);
  assert.equal(cancel(forDev, dev), 403);
  assert.deepEqual(queued(), [executionId]);
  assert.equal(cancel("super-token", dev), 200);
  assert.deepEqual(queued(), []);
});

test("a request that's malformed is refused as such, not failed", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { stepId, executionId } = harness.submit(workspace);
  const status = (name: string, body: unknown) =>
    request(harness, name, typeof body === "string" ? body : JSON.stringify(body)).status;
  const run = { workspaceId: workspace, module: "test", target: "ok", arguments: [] };
  const cases: [string, unknown][] = [
    ["submit_workflow", "{"],
    ["submit_workflow", "null"],
    ["submit_workflow", "[]"],
    ["submit_workflow", { ...run, arguments: undefined }],
    ["submit_workflow", { ...run, arguments: {} }],
    ["submit_workflow", { ...run, workspaceId: [workspace] }],
    ["submit_workflow", { ...run, module: 1 }],
    ["submit_workflow", { ...run, retries: 3 }],
    ["submit_workflow", { ...run, requires: [] }],
    ["submit_workflow", { ...run, memo: "x" }],
    ["submit_workflow", { ...run, idempotencyKey: 1 }],
    ["rerun_step", { workspaceId: workspace }],
    ["rerun_step", { workspaceId: workspace, stepId: 1 }],
    ["cancel_execution", { workspaceId: workspace, executionId: [executionId] }],
    ["cancel_execution", { workspaceId: workspace }],
    ["register_manifests", { workspaceId: workspace }],
    ["archive_module", { workspaceId: workspace }],
    ["create_session", { workspaceId: { id: workspace } }],
    ["stop_worker", { workspaceId: workspace, workerId: 1 }],
    ["pause_workspace", { workspaceId: 1 }],
    ["get_catalog", { workspaceId: [] }],
    ["create_workspace", { name: "x", baseId: [workspace] }],
  ];
  for (const [name, body] of cases) {
    assert.equal(status(name, body), 400, `${name} ${JSON.stringify(body)}`);
  }
  // Nor is a topic socket's frame.
  harness.subscribe("t", 1, "workspaces");
  for (const frame of ["{", "null", "[2, null, null]", '[2, 2, {"a": 1}]']) {
    harness.engine.message("t", frame);
  }
  // Nothing was lost along the way.
  assert.deepEqual(harness.closes, []);
  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 2);
});

test("a delay, timeout or dependency that isn't a number is refused", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const submit = (options: object) =>
    request(
      harness,
      "submit_workflow",
      JSON.stringify({ workspaceId: workspace, module: "test", target: "ok", arguments: [], ...options }),
    );
  for (const options of [
    { delayMs: "5" },
    { delayMs: 1.5 },
    { timeoutMs: "x" },
    { waitFor: "x" },
    { waitFor: ["0"] },
  ]) {
    assert.equal(submit(options).status, 400, JSON.stringify(options));
  }
  const { count } = harness.sql.get<{ count: number }>("SELECT count(*) AS count FROM runs")!;
  assert.equal(count, 0);
  const { body } = submit({ delayMs: 5, timeoutMs: 1000, waitFor: [] });
  harness.advance(5);
  assert.deepEqual(harness.executes("a"), [body.executionId]);
});

test("a schema that would recurse forever, or can't be compiled, or backtracks badly, is refused", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const ask = (id: number, schema: unknown, initial: unknown = null) => {
    harness.call("a", id, "submit_input", [
      root, "?", {}, JSON.stringify(schema), null, null, null, initial, null,
    ]);
    return harness.sent.find((s) => s.conn === "a" && s.frame[1] === id && s.frame[0] !== 1)!
      .frame;
  };
  assert.equal(ask(1, { $ref: "#" }, {})[0], 3);
  assert.equal(ask(2, { anyOf: [{ $ref: "#" }, { $ref: "#/anyOf/0" }] }, 1)[0], 3);
  assert.equal(ask(3, { patternProperties: { "(": {} } })[0], 3);
  assert.equal(ask(4, { type: "string", pattern: "^(a+)+$" })[0], 3);
  assert.equal(ask(5, { patternProperties: { "^(a|aa)*$": {} } })[0], 3);
  assert.equal(ask(6, { type: "string", pattern: "(.)\\1" })[0], 3);
  // Nested deeply through references, it runs out of budget rather than stack.
  const n = { type: "array", items: { anyOf: [{ $ref: "#/$defs/n" }, { $ref: "#/$defs/n" }] } };
  let value: unknown = "x";
  for (let i = 0; i < 40; i++) value = [value];
  assert.equal(ask(7, { $defs: { n }, $ref: "#/$defs/n" }, value)[0], 3);
  assert.deepEqual(harness.closes, []);
  assert.equal(ask(8, { type: "string", pattern: "^[a-z]+(-[a-z]+)?$" })[0], 2);
});

test("a schema's keywords and an answer's keys are their own, not the prototype's", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const ask = (id: number, schema: unknown) => {
    harness.call("a", id, "submit_input", [
      root, "?", {}, JSON.stringify(schema), null, null, null, null, null,
    ]);
    return harness.reply("a", id)[2] as string;
  };
  const respond = (inputId: string, value: unknown) =>
    harness.post("respond_input", { inputId, value }).error;
  const closed = ask(1, { type: "object", additionalProperties: false });
  assert.equal(respond(closed, { constructor: 1 }), "validation_failed");
  assert.equal(respond(ask(2, { type: "object", required: ["toString"] }), {}), "validation_failed");
  assert.equal(respond(ask(3, { enum: [{ a: 1 }] }), { constructor: 1 }), "validation_failed");
});

test("an asset's paths can be named like anything", () => {
  const { harness, workspace } = setup();
  const key = "a".repeat(64);
  const entries = ["constructor", "__proto__", "toString"].map((path) => ({
    path,
    blobKey: key,
    size: 1,
  }));
  const { assetId, totalCount } = harness.post("create_asset", { workspaceId: workspace, entries });
  assert.equal(totalCount, 3);
  assert.deepEqual(Object.keys(harness.get(`asset/${assetId}`).entries).sort(), [
    "__proto__",
    "constructor",
    "toString",
  ]);
  const twice = harness.post("create_asset", {
    workspaceId: workspace,
    entries: [entries[0], entries[0]],
  });
  assert.deepEqual(twice.details, { entries: "duplicate_path" });
});

function topicSocket(harness: Harness, conn: string, token: string) {
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/topics",
    query: {},
    headers: {
      "sec-websocket-protocol": `bearer.${Buffer.from(token).toString("base64url")}, v1`,
      host: "p1.localhost:7777",
    },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set(conn, upgrade.attachment);
  harness.engine.opened(conn, upgrade.attachment);
}

test("a topic socket is closed when its token is revoked, across losing memory", () => {
  const { harness, post, staging } = secured();
  const { token, externalId } = post("create_token", { workspaces: ["staging"] });
  const { token: other } = post("create_token", { workspaces: ["staging"] });
  topicSocket(harness, "t", token);
  topicSocket(harness, "u", other);
  harness.engine.message("t", JSON.stringify([2, 1, `workspaces/${staging}/queue`]));
  const attachment = harness.sockets.get("t");
  harness.restart();
  assert.equal(as(harness, "super-token", "POST", "/api/revoke_token", { externalId }).status, 204);
  assert.deepEqual(harness.closes.map((c) => c.conn), ["t"]);
  // One that's somehow still open can't subscribe.
  harness.sockets.set("t", attachment);
  harness.restart();
  harness.engine.message("t", JSON.stringify([2, 2, `workspaces/${staging}/queue`]));
  assert.deepEqual(harness.closes.map((c) => c.conn), ["t", "t"]);
  assert.ok(!harness.sent.some((s) => s.conn === "t" && s.frame[1] === 2));
});

test("a topic socket opened with Studio's token is closed once the token expires", async () => {
  const { jwks, mint } = await studio();
  const harness = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  harness.engine.fetched("https://studio.test/.well-known/jwks.json", 200, jwks);
  const post = (name: string, body: unknown) =>
    as(harness, "super-token", "POST", `/api/${name}`, body).body;
  const staging = post("create_workspace", { name: "staging" }).id as string;
  topicSocket(harness, "t", mint({ workspaces: ["staging"], exp: 1_010 }));
  harness.engine.message("t", JSON.stringify([2, 1, `workspaces/${staging}/queue`]));
  const run = { workspaceId: staging, module: "test", target: "ok", arguments: [] };
  post("submit_workflow", run);
  const updates = () => harness.sent.filter((s) => s.conn === "t" && s.frame[0] === 3).length;
  assert.equal(updates(), 1);
  harness.restart();
  harness.now = 1_010_001;
  post("submit_workflow", run);
  assert.equal(updates(), 1);
  assert.deepEqual(harness.closes.map((c) => c.conn), ["t"]);
});

test("a Studio token's claims are read as UTF-8", async () => {
  const { jwks, mint } = await studio();
  const harness = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  harness.engine.fetched("https://studio.test/.well-known/jwks.json", 200, jwks);
  const staging = as(harness, "super-token", "POST", "/api/create_workspace", { name: "staging" })
    .body.id;
  const token = mint({ sub: "jöe-☃", workspaces: ["staging"] });
  const { runId } = as(harness, token, "POST", "/api/submit_workflow", {
    workspaceId: staging,
    module: "test",
    target: "ok",
    arguments: [],
  }).body;
  const topic = as(harness, token, "GET", `/topics/workspaces/${staging}/runs/${runId}`).body;
  assert.deepEqual(topic.createdBy, { type: "user", externalId: "jöe-☃" });
});

test("a browser at the root is sent to Studio, to find the project by its host", () => {
  const harness = new Harness(true, { studioUrl: "https://studio.test", project: "demo" });
  const open = (accept: string) =>
    harness.engine.http({
      method: "GET",
      path: "/",
      query: {},
      headers: { accept, host: "coflux.example.com:7777" },
      body: "",
    });
  const browser = open("text/html,application/xhtml+xml,*/*;q=0.8");
  assert.equal(browser.status, 302);
  assert.equal(
    browser.headers?.["location"],
    "https://studio.test/open?host=coflux.example.com%3A7777",
  );
  assert.equal(open("application/json").status, 401, "only a browser");
});
