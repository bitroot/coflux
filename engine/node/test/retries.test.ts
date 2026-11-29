// Retrying a failed execution: who's waiting on it, and where it stops.

import assert from "node:assert/strict";
import { test } from "node:test";
import { attemptOf, handle, setup } from "./harness.ts";
import { attempts } from "./scenarios.ts";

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
    harness.message("a", "put_error", [id, ["Boom", `failed ${attempt}`, []]]);
    harness.message("a", "notify_terminated", [[id]]);
  }
  assert.deepEqual(harness.reply("a", 2)[2], {
    winner: 0,
    status: "error",
    error: { type: "Boom", message: "failed 2" },
  });
  assert.ok(!harness.executes("a").includes(`${run}:${step}:3`));
  assert.equal(attempts(harness, child), 2);
});

test("a run whose retries are spent has the last failure as its result", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace, "ok", {
    retries: { limit: 1, backoffMinMs: 0, backoffMaxMs: 0 },
  });
  harness.fail("a", executionId, { type: "RuntimeError", message: "first" });
  assert.equal(harness.result(workspace, runId), null, "a retry is under way");
  harness.fail("a", attemptOf(executionId, 2), { type: "RuntimeError", message: "second" });
  assert.deepEqual(harness.executes("a"), [executionId, attemptOf(executionId, 2)]);
  const result = harness.result(workspace, runId);
  assert.deepEqual([result.type, result.error.message, result.retry], ["error", "second", null]);
});

test("an error that says it can't be retried isn't, whatever the limit, and one that says it can is", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok"], { concurrency: 0 });
  const retries = { limit: 3, backoffMinMs: 0, backoffMaxMs: 0 };
  const final = harness.submit(workspace, "ok", { retries });
  const again = harness.submit(workspace, "ok", { retries });

  harness.fail("a", final.executionId, { type: "ValueError", message: "bad input", retryable: false });
  harness.fail("a", again.executionId, { type: "RuntimeError", message: "transient", retryable: true });
  assert.deepEqual(harness.executes("a"), [
    final.executionId,
    again.executionId,
    attemptOf(again.executionId, 2),
  ]);
  const result = harness.result(workspace, final.runId);
  assert.deepEqual([result.type, result.error.type, result.retryable], ["error", "ValueError", false]);
  assert.equal(harness.execution(workspace, again.executionId).result.retry, 2);
});

test("a retry waits out its backoff, which grows from the least to the most as the limit nears", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace, "ok", {
    retries: { limit: 3, backoffMinMs: 100, backoffMaxMs: 300 },
  });
  for (const [attempt, delay] of [[1, 100], [2, 200], [3, 300]] as const) {
    harness.fail("a", attemptOf(executionId, attempt));
    const next = attemptOf(executionId, attempt + 1);
    harness.advance(delay - 1);
    assert.ok(!harness.executes("a").includes(next), `${next} waits ${delay}ms`);
    harness.advance(1);
    assert.ok(harness.executes("a").includes(next), `${next} goes after ${delay}ms`);
  }
  harness.fail("a", attemptOf(executionId, 4));
  harness.advance(10_000);
  assert.equal(harness.executes("a").length, 4);
});

test("a backoff needn't come to a whole number of milliseconds", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  // A third of the way from none to 100ms, after the second failure of four.
  const limited = harness.submit(workspace, "ok", {
    retries: { limit: 4, backoffMinMs: 0, backoffMaxMs: 100 },
  }).executionId;
  harness.fail("a", attemptOf(limited, 1));
  harness.advance(0);
  harness.fail("a", attemptOf(limited, 2));
  harness.advance(32);
  assert.ok(!harness.executes("a").includes(attemptOf(limited, 3)));
  harness.advance(2);
  assert.ok(harness.executes("a").includes(attemptOf(limited, 3)));

  // Without a limit it's anywhere between the two.
  const unlimited = harness.submit(workspace, "ok", {
    retries: { backoffMinMs: 100, backoffMaxMs: 200 },
  }).executionId;
  harness.fail("a", attemptOf(unlimited, 1));
  harness.advance(99);
  assert.ok(!harness.executes("a").includes(attemptOf(unlimited, 2)));
  harness.advance(101);
  assert.ok(harness.executes("a").includes(attemptOf(unlimited, 2)));
});

test("retries without a limit go on, each after its backoff", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace, "ok", {
    retries: { backoffMinMs: 200, backoffMaxMs: 200 },
  });
  for (let attempt = 1; attempt <= 5; attempt++) {
    harness.fail("a", attemptOf(executionId, attempt));
    const next = attemptOf(executionId, attempt + 1);
    harness.advance(199);
    assert.ok(!harness.executes("a").includes(next), `${next} waits 200ms`);
    harness.advance(1);
    assert.ok(harness.executes("a").includes(next), `${next} goes after 200ms`);
  }
  assert.equal(harness.result(workspace, runId), null);
});
