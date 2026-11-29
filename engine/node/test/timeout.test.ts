// Running out of time: the worker says so, and the engine records it, cancels
// what the execution started, and retries it if it may.

import assert from "node:assert/strict";
import { test } from "node:test";
import { attemptOf, handle, setup } from "./harness.ts";

test("an execution that runs out of time is recorded as timed out, cancels what it started, and is retried with the same time", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const { runId, executionId: first } = harness.submit(workspace, "ok", {
    timeoutMs: 5_000,
    retries: { limit: 1, backoffMinMs: 0, backoffMaxMs: 0 },
  });
  assert.equal(harness.executed("a", first)!.timeoutMs, 5_000);
  const child = harness.child("a", first, "child");

  const before = harness.mark();
  harness.timeout("a", first);
  const second = attemptOf(first, 2);
  assert.deepEqual(harness.execution(workspace, first).result, { createdBy: null, type: "timeout", retry: 2 });
  assert.equal(harness.execution(workspace, child).result.type, "cancelled");
  assert.deepEqual(harness.aborts("a"), [child]);
  assert.deepEqual(
    harness.since(before, "a").map((frame) => [frame[1].command, frame[1].params[0]]),
    [["abort", child], ["execute", second]],
  );
  assert.equal(harness.executed("a", second)!.timeoutMs, 5_000);

  assert.equal(harness.result(workspace, runId), null);
  harness.finish("a", second, "done");
  assert.equal(harness.result(workspace, runId).value.data, "done");
});

test("an execution out of time with no retries is what its waiter is told, and ends everything under it, however deep", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const { runId, executionId: root } = harness.submit(workspace);
  const child = harness.child("a", root, "child", [], { timeoutMs: 2_000 });
  assert.equal(harness.executed("a", child)!.timeoutMs, 2_000);
  const grandchild = harness.child("a", child, "child");
  const great = harness.child("a", grandchild, "child");
  const waiting = harness.select("a", root, [handle(child)]);

  harness.timeout("a", child);
  assert.deepEqual(harness.answer("a", waiting), { value: { winner: 0, status: "timeout" } });
  assert.deepEqual(harness.execution(workspace, child).result, { createdBy: null, type: "timeout", retry: null });
  for (const below of [grandchild, great]) {
    assert.equal(harness.execution(workspace, below).result.type, "cancelled", below);
  }
  assert.deepEqual(harness.aborts("a").sort(), [grandchild, great].sort());
  assert.equal(harness.execution(workspace, root).result, null, "the parent carries on");

  harness.timeout("a", root);
  assert.equal(harness.result(workspace, runId).type, "timeout");
});
