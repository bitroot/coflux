// When and where work runs: the tags a worker must have, what an execution
// waits for before it starts, and the timer that brings it due.

import assert from "node:assert/strict";
import { test } from "node:test";
import type { Tags } from "../../core/src/state.ts";
import { canMeet } from "../../core/src/tags.ts";
import { attemptOf, handle, raw, setup } from "./harness.ts";
import { attempts, parent } from "./scenarios.ts";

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
  assert.ok(!harness.executes("plain").includes(needsGpu), "though it has room");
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
  harness.message("gpu", "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 0]);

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
  assert.ok(harness.executes("gpu").includes(inherits));
  assert.ok(!harness.executes("plain").includes(inherits));
  assert.ok(harness.executes("plain").includes(drops));
  const topic = harness.topic(workspace, runId);
  assert.deepEqual(topic.requires, { gpu: ["a"] });
  assert.deepEqual(topic.steps[`${runId}:3`].requires, { gpu: [] });
});

test("a tag of any value is met by the key, and meets only a requirement for any", () => {
  const p = (provides: Tags, accepts: Tags = {}) => ({ provides, accepts });
  const cases: [ReturnType<typeof p>, Tags, boolean][] = [
    [p({ gpu: ["a100"] }), { gpu: true }, true],
    [p({ gpu: true }), { gpu: true }, true],
    [p({ gpu: true }), { gpu: ["a100"] }, false],
    [p({}), { gpu: true }, false],
    [p({ gpu: [] }), { gpu: true }, false],
    [p({}, { gpu: true }), { gpu: ["a100"] }, true],
    [p({}, { gpu: true }), { gpu: true }, true],
    [p({}, { gpu: true }), {}, false],
    [p({}, { gpu: ["a100"] }), { gpu: true }, true],
    [p({}, { gpu: ["a100"] }), { gpu: ["h100"] }, false],
    [p({ gpu: true }, { pool: ["x"] }), { gpu: true }, false],
  ];
  for (const [{ provides, accepts }, requires, expected] of cases) {
    assert.equal(
      canMeet(provides, accepts, requires),
      expected,
      JSON.stringify({ provides, accepts, requires }),
    );
  }
});

test("work can require a tag with any value, or drop one with false", () => {
  const { harness, workspace } = setup();
  const connect = (conn: string, provides: unknown) => {
    const { sessionId } = harness.post("create_session", { workspaceId: workspace, provides });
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
    harness.message(conn, "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 0]);
  };
  connect("a100", { gpu: ["a100"] });
  connect("some", { gpu: true });
  harness.worker("plain", workspace, ["child"]);

  const { executionId: root, runId } = harness.post("submit_workflow", {
    workspaceId: workspace,
    module: "test",
    target: "ok",
    arguments: [],
    requires: { gpu: true },
  });
  assert.ok(!harness.executes("plain").includes(root));
  const host = harness.executes("a100").includes(root) ? "a100" : "some";
  assert.ok(harness.executes(host).includes(root));
  const particular = harness.child(host, 1, root, "child", [], { requires: { gpu: ["a100"] } });
  const drops = harness.child(host, 2, root, "child", [], { requires: { gpu: false } });
  assert.ok(harness.executes("a100").includes(particular));
  assert.ok(
    ["plain", "a100", "some"].some((conn) => harness.executes(conn).includes(drops)),
    "with nothing required, anything can run it",
  );
  assert.deepEqual(harness.topic(workspace, runId).steps[`${runId}:3`].requires, { gpu: [] });
  assert.deepEqual(harness.topic(workspace, runId).requires, { gpu: true });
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

test("an execution suspended until a time resumes then and not before, unless it's cancelled first", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const first = harness.submit(workspace).executionId as string;
  const second = harness.suspend("a", first, { executeAfter: harness.now + 1_000 });
  assert.deepEqual(harness.aborts("a"), [first]);
  assert.equal(harness.get(`workspaces/${workspace}/queue`)[second].executeAfter, harness.now + 1_000);
  harness.advance(999);
  assert.ok(!harness.executes("a").includes(second));
  harness.advance(1);
  assert.ok(harness.executes("a").includes(second));

  const third = harness.suspend("a", second, { executeAfter: harness.now + 1_000 });
  assert.equal(harness.cancel(workspace, third).status, 200);
  harness.advance(1_000);
  assert.ok(!harness.executes("a").includes(third));
  assert.equal(harness.execution(workspace, third).completion.kind, "cancelled");
});

test("a step told to wait for two of its arguments starts only once both have results", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const first = harness.child("a", root, "child");
  const second = harness.child("a", root, "child");
  const consumer = harness.child(
    "a",
    root,
    "child",
    [
      ["raw", null, [["execution", first]]],
      ["raw", null, [["execution", second]]],
    ],
    { waitFor: [0, 1] },
  );
  const waiting = () => harness.get(`workspaces/${workspace}/queue`)[consumer].dependencies;
  assert.deepEqual(waiting(), [
    { type: "execution", executionId: first },
    { type: "execution", executionId: second },
  ]);

  harness.finish("a", first, 1);
  assert.ok(!harness.executes("a").includes(consumer));
  assert.deepEqual(waiting(), [{ type: "execution", executionId: second }]);

  harness.finish("a", second, 2);
  assert.ok(harness.executes("a").includes(consumer));
});

test("a run or a child given a delay is sent at its time and not before", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const root = harness.submit(workspace, "ok", { delayMs: 500 }).executionId as string;
  const queue = () => harness.get(`workspaces/${workspace}/queue`);
  assert.equal(queue()[root].executeAfter, harness.now + 500);
  harness.advance(499);
  assert.deepEqual(harness.executes("a"), []);
  harness.advance(1);
  assert.deepEqual(harness.executes("a"), [root]);

  const child = harness.child("a", root, "child", [], { delayMs: 500 });
  assert.equal(queue()[child].executeAfter, harness.now + 500);
  assert.deepEqual(queue()[child].dependencies, [], "not waiting on anything but its time");
  harness.advance(499);
  assert.deepEqual(harness.executes("a"), [root]);
  harness.advance(1);
  assert.deepEqual(harness.executes("a"), [root, child]);
});

test("a run cancelled before its time is cancelled, and isn't sent when its time comes", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace, "ok", { delayMs: 10_000 });
  assert.equal(harness.cancel(workspace, executionId).status, 200);
  assert.equal(harness.result(workspace, runId).type, "cancelled");
  assert.deepEqual(harness.get(`workspaces/${workspace}/queue`), {});

  harness.advance(10_000);
  assert.deepEqual(harness.executes("a"), []);
  assert.deepEqual(harness.aborts("a"), []);
});

test("an execution that cancels its child stops it, and whatever waits on the child is told", () => {
  const { harness, workspace } = setup();
  const { runId, executionId: root } = harness.submit(workspace);
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const child = harness.child("a", root, "child");
  assert.ok(harness.executes("a").includes(child));
  const parked = harness.select("a", root, [handle(child)]);

  const cancelled = harness.call("a", "cancel", [[handle(child)], root]);
  assert.deepEqual(harness.answer("a", cancelled), { value: null });
  assert.deepEqual(harness.aborts("a"), [child]);
  assert.deepEqual(harness.answer("a", parked), { value: { winner: 0, status: "cancelled" } });
  // And at once, to whatever asks afterwards.
  const later = harness.select("a", root, [handle(child)]);
  assert.deepEqual(harness.answer("a", later), { value: { winner: 0, status: "cancelled" } });
  assert.equal(harness.execution(workspace, child).completion.kind, "cancelled");

  // The execution that cancelled it carries on to a result of its own.
  harness.message("a", "notify_terminated", [[child]]);
  harness.finish("a", root, "handled");
  assert.equal(harness.result(workspace, runId).value.data, "handled");
});

test("cancelling a run reaches through each run it spawned, down to a task under the last", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace, ["ok", "middle", "leaf"]);
  const step = harness.child("a", root, "middle", [], { type: "workflow" });
  const middle = harness.execution(workspace, step).result.execution.executionId as string;
  assert.ok(harness.executes("a").includes(middle));
  const leaf = harness.child("a", middle, "leaf");
  assert.ok(harness.executes("a").includes(leaf));

  assert.equal(harness.cancel(workspace, root).status, 200);
  for (const id of [root, middle]) {
    assert.equal(harness.result(workspace, id.split(":")[0]!).type, "cancelled", id);
  }
  for (const id of [root, middle, leaf]) {
    assert.equal(harness.execution(workspace, id).completion.kind, "cancelled", id);
  }
  assert.deepEqual(harness.aborts("a").sort(), [root, middle, leaf].sort());
});

test("a poll is answered at once: with nothing while the execution runs, and with its value once it has one", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const child = harness.child("a", root, "child", [raw(1)]);

  const before = harness.mark();
  const pending = harness.select("a", root, [handle(child)], { timeoutMs: 0 });
  assert.deepEqual(harness.answer("a", pending), { value: null });
  assert.deepEqual(harness.since(before, "a"), [[2, pending, null]], "and nothing else: no abort");
  assert.equal(attempts(harness, root), 1, "it doesn't suspend");

  // One with time to wait is answered as soon as there's a result, and only then.
  const waiting = harness.select("a", root, [handle(child)], { timeoutMs: 5_000 });
  assert.equal(harness.answer("a", waiting), undefined);
  harness.finish("a", child, 42);
  const value = { value: { winner: 0, status: "ok", value: raw(42) } };
  assert.deepEqual(harness.answer("a", waiting), value);
  const answered = harness.mark();
  harness.advance(5_000);
  assert.deepEqual(harness.since(answered, "a"), [], "the timeout comes to nothing");

  for (const timeoutMs of [0, 5_000]) {
    assert.deepEqual(harness.answer("a", harness.select("a", root, [handle(child)], { timeoutMs })), value);
  }
});

test("a run that suspends has the result of the attempt that resumes it, however many times it suspends", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok"], { concurrency: 1 });
  const { runId, executionId: first } = harness.submit(workspace);
  const second = harness.suspend("a", first);
  assert.deepEqual(harness.aborts("a"), [first]);
  assert.equal(second, attemptOf(first, 2));
  assert.equal(harness.result(workspace, runId), null);
  const third = harness.suspend("a", second);
  assert.deepEqual(harness.executes("a"), [first, second, third]);
  harness.finish("a", third, "resumed");
  assert.equal(harness.result(workspace, runId).value.data, "resumed");
});
