// Results taken from elsewhere instead of running again: the cache, defer and
// memo.

import assert from "node:assert/strict";
import { test } from "node:test";
import { handle, raw, setup } from "./harness.ts";
import { CACHE, parent } from "./scenarios.ts";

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
  assert.deepEqual(harness.answer("a", harness.select("a", second, [handle(hit)])), {
    value: { winner: 0, status: "ok", value: raw(84) },
  });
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

test("a cache hit needs the same key: the arguments it's keyed on, its namespace and its version", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  // Whether a child was taken from the cache, rather than sent to the worker.
  const cached = (target: string, args: unknown[], cache: object) => {
    const id = harness.child("a", root, target, args, { cache: { ...CACHE, ...cache } });
    const hit = !harness.executes("a").includes(id);
    if (!hit) harness.finish("a", id, args.length);
    return hit;
  };
  assert.equal(cached("child", [raw(1), raw("x")], {}), false);
  assert.equal(cached("child", [raw(1), raw("x")], {}), true);
  assert.equal(cached("child", [raw(2), raw("x")], {}), false, "other arguments");
  assert.equal(cached("child", [raw(1), raw("x")], { version: "2" }), false, "another version");
  assert.equal(cached("child", [raw(1), raw("x")], { version: "2" }), true);
  assert.equal(cached("child", [raw(1), raw("x")], { namespace: "elsewhere" }), false);
  // A target's namespace is its module and name, so another target can share it.
  assert.equal(cached("ok", [raw(1), raw("x")], { namespace: "test:child" }), true);
  assert.equal(cached("ok", [raw(1), raw("x")], {}), false, "another target");

  // Keyed on some arguments, the others don't matter.
  assert.equal(cached("child", [raw(1), raw("y")], { params: [0] }), false);
  assert.equal(cached("child", [raw(1), raw("z")], { params: [0] }), true);
  assert.equal(cached("child", [raw(3), raw("z")], { params: [0] }), false);
});
