// Work going to the workers that can run it, what a child workflow becomes, and
// what an execution that's finished can still do.

import assert from "node:assert/strict";
import { test } from "node:test";
import { handle, json, raw, setup } from "./harness.ts";
import { attempts, parent } from "./scenarios.ts";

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

test("a suspend from an execution that's already finished starts nothing", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);
  harness.post("cancel_execution", { workspaceId: workspace, executionId });
  harness.message("a", "suspend", [executionId, null]);
  assert.equal(attempts(harness, executionId), 1);
});

test("a run's arguments reach its worker as the values it was given, and one that isn't JSON is refused", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok"], { module: "app" });
  const nested = { users: [{ name: "Alice", tags: [1, null] }], meta: { deep: { on: false } } };
  const { executionId } = harness.submit(workspace, "ok", {
    module: "app",
    arguments: [json(1), json({ a: [true, null] }), json("hello"), json(null), json([[], {}]), json(nested)],
  });
  assert.deepEqual(harness.executed("a", executionId)!.arguments, [
    raw(1),
    raw({ type: "dict", items: ["a", [true, null]] }),
    raw("hello"),
    raw(null),
    raw([[], { type: "dict", items: [] }]),
    raw({
      type: "dict",
      items: [
        "users",
        [{ type: "dict", items: ["name", "Alice", "tags", [1, null]] }],
        "meta",
        { type: "dict", items: ["deep", { type: "dict", items: ["on", false] }] },
      ],
    }),
  ]);

  const run = { workspaceId: workspace, module: "app", target: "ok" };
  assert.deepEqual(harness.request("submit_workflow", { ...run, arguments: [json(1), ["json", "{"]] }), {
    status: 400,
    body: { error: "bad_request", details: { arguments: { "1": "not_json" } } },
  });
});

test("an error is kept with its type, message and frames, and whoever waits on it is told its type and message", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const { runId, executionId: root } = harness.submit(workspace);
  const child = harness.child("a", root, "child");
  const waiting = harness.select("a", root, [handle(child)]);
  harness.fail("a", child, {
    type: "ValueError",
    message: "bad",
    frames: [["main.py", 3, "go", "raise ValueError('bad')"]],
    retryable: false,
  });
  assert.deepEqual(harness.answer("a", waiting), {
    value: { winner: 0, status: "error", error: { type: "ValueError", message: "bad" } },
  });
  const { result } = harness.execution(workspace, child);
  assert.deepEqual(result.error, {
    type: "ValueError",
    message: "bad",
    frames: [{ file: "main.py", line: 3, name: "go", code: "raise ValueError('bad')" }],
  });
  assert.equal(result.retryable, false);

  harness.fail("a", root, { type: "builtins.RuntimeError", message: "it failed" });
  assert.deepEqual(harness.result(workspace, runId).error, {
    type: "builtins.RuntimeError",
    message: "it failed",
    frames: [],
  });
});

test("a run's result is what its execution returned, nothing included", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const answered = harness.submit(workspace);
  const empty = harness.submit(workspace);
  assert.equal(harness.result(workspace, answered.runId), null);
  harness.finish("a", answered.executionId, 42);
  harness.finish("a", empty.executionId, null);
  assert.deepEqual(harness.result(workspace, answered.runId), {
    createdBy: null,
    type: "value",
    value: { type: "raw", data: 42, references: [] },
  });
  assert.deepEqual(harness.result(workspace, empty.runId).value, { type: "raw", data: null, references: [] });
  assert.deepEqual(harness.executes("a"), [answered.executionId, empty.executionId]);
});

test("an asset given as a run's argument reaches its worker as a reference, and one that doesn't exist is refused", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok"], { concurrency: 0 });
  const { executionId: maker } = harness.submit(workspace);
  const entries = { "data.csv": ["a".repeat(64), 3, {}] };
  const [asset] = harness.reply("a", harness.call("a", "put_asset", [maker, "named", entries]))[2];

  const { executionId } = harness.submit(workspace, "ok", { arguments: [["asset", asset]] });
  assert.deepEqual(harness.executed("a", executionId)!.arguments, [
    ["raw", { type: "ref", index: 0 }, [["asset", asset, "named", 1, 3]]],
  ]);
  assert.deepEqual(harness.request("submit_workflow", {
    workspaceId: workspace, module: "test", target: "ok", arguments: [["asset", "A999"]],
  }), { status: 404, body: { error: "not_found", details: { arguments: "asset_unknown" } } });
});

test("a run submitted again under its idempotency key is the same run, for a day, in its workspace", () => {
  const { harness, workspace } = setup();
  const { id: other } = harness.post("create_workspace", { name: "other" });
  harness.worker("a", workspace);
  const first = harness.submit(workspace, "ok", { arguments: [json(1)], idempotencyKey: "k" });
  assert.deepEqual(harness.submit(workspace, "ok", { arguments: [json(1)], idempotencyKey: "k" }), first);
  // The key alone decides: what's submitted with it the second time is ignored.
  assert.deepEqual(harness.submit(workspace, "ok", { arguments: [json(2)], idempotencyKey: "k" }), first);
  assert.deepEqual(harness.executes("a"), [first.executionId]);
  assert.deepEqual(harness.executed("a", first.executionId)!.arguments, [raw(1)]);

  assert.notEqual(harness.submit(other, "ok", { idempotencyKey: "k" }).runId, first.runId);
  assert.notEqual(harness.submit(workspace, "ok", { idempotencyKey: "j" }).runId, first.runId);
  harness.now += 24 * 60 * 60 * 1000;
  const later = harness.submit(workspace, "ok", { idempotencyKey: "k" });
  assert.notEqual(later.runId, first.runId);
  assert.equal(harness.submit(workspace, "ok", { idempotencyKey: "k" }).runId, later.runId);
});

test("a target is its module and its name, and goes to a worker that declared both", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, { app: { workflow: ["main"] }, compute: { task: ["double"] } }, { concurrency: 0 });
  harness.worker("b", workspace, { app: { task: ["double"] } }, { concurrency: 0 });
  const { executionId: root } = harness.submit(workspace, "main", { module: "app" });
  const child = harness.child("a", root, "double", [raw(5)], { module: "compute" });
  const elsewhere = harness.child("a", root, "double", [raw(5)], { module: "app" });
  assert.deepEqual(harness.executes("a"), [root, child]);
  assert.deepEqual(harness.executes("b"), [elsewhere]);
  assert.deepEqual(
    [harness.executed("a", child)!.module, harness.executed("a", child)!.target],
    ["compute", "double"],
  );
});

test("a step run again is a new attempt, and the run's result becomes what that attempt returns", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, stepId, executionId } = harness.submit(workspace);
  harness.finish("a", executionId, "first");
  assert.equal(harness.result(workspace, runId).value.data, "first");

  assert.deepEqual(harness.post("rerun_step", { workspaceId: workspace, stepId }), {
    attempt: 2,
    executionId: `${stepId}:2`,
  });
  assert.deepEqual(harness.executes("a"), [executionId, `${stepId}:2`]);
  assert.equal(harness.result(workspace, runId), null, "not yet");
  harness.finish("a", `${stepId}:2`, "again");
  assert.equal(harness.result(workspace, runId).value.data, "again");
  assert.equal(harness.execution(workspace, executionId).result.value.data, "first");
});

test("a child workflow keeps its timeout, and recurs, waiting its delay between times and not twice before the first", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, { test: { workflow: ["ok", "child"], task: [] } }, { concurrency: 0 });
  const root = harness.submit(workspace).executionId as string;
  harness.child("a", root, "child", [], { type: "workflow", timeoutMs: 5_000, recurrent: true, delayMs: 1_000 });
  assert.equal(harness.executes("a").length, 1);
  harness.advance(1_000);
  assert.equal(harness.executes("a").length, 2);
  const first = harness.executes("a")[1]!;
  assert.equal(harness.executed("a", first)!.timeoutMs, 5_000);

  harness.finish("a", first, null);
  assert.equal(harness.executes("a").length, 2);
  harness.advance(1_000);
  assert.equal(harness.executes("a").length, 3);
  assert.equal(harness.executes("a")[2], first.replace(/1$/, "2"));
});
