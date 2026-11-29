// What a project's used: attempts assigned, runs begun and sessions opened, by
// period.

import assert from "node:assert/strict";
import { test } from "node:test";
import { handle, setup } from "./harness.ts";
import { CACHE } from "./scenarios.ts";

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
