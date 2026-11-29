// A recurrent step, which goes round again until it returns something.

import assert from "node:assert/strict";
import { test } from "node:test";
import { attemptOf, handle, setup } from "./harness.ts";
import { attempts, parent } from "./scenarios.ts";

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

test("a recurrent step with no delay goes round at once, and stops on an error, which is the answer", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const first = harness.child("a", root, "child", [], { recurrent: true });
  const waiting = harness.select("a", root, [handle(first)]);
  for (const attempt of [1, 2, 3]) {
    assert.ok(harness.executes("a").includes(attemptOf(first, attempt)), `round ${attempt}`);
    harness.finish("a", attemptOf(first, attempt), null);
  }
  harness.fail("a", attemptOf(first, 4), { type: "RuntimeError", message: "crash" });
  harness.advance(10_000);
  assert.equal(attempts(harness, first), 4);
  assert.deepEqual(harness.answer("a", waiting), {
    value: { winner: 0, status: "error", error: { type: "RuntimeError", message: "crash" } },
  });
});
