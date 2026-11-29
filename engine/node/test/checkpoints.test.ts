// Checkpoints: what each attempt of a step is handed, and what it leaves.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, attemptOf, setup } from "./harness.ts";
import { coldSetup, coldState, parent } from "./scenarios.ts";

let requests = 100;

const handed = (harness: Harness, id: string) =>
  harness.sent.find((s) => s.frame[1]?.command === "execute" && s.frame[1].params[0] === id)!
    .frame[1].params[8];

function update(harness: Harness, conn: string, id: string, set: object, reset: string[] = []) {
  harness.call(conn, requests++, "checkpoint_update", [id, set, reset]);
}

function suspend(harness: Harness, conn: string, id: string): string {
  harness.message(conn, "suspend", [id, null]);
  harness.message(conn, "notify_terminated", [[id]]);
  return harness.executes(conn).at(-1)!;
}

// Plain values, as the run topic shows an attempt's transition.
function transition(harness: Harness, workspace: string, id: string) {
  const { before, after } = harness.execution(workspace, id).checkpoints;
  const plain = (s: Record<string, any>) =>
    Object.fromEntries(Object.entries(s).map(([name, value]) => [name, value.data]));
  return { before: plain(before), after: plain(after) };
}

const raw = (value: unknown) => ["raw", value, []];

test("a reset stays reset through a later write in the same attempt, and through attempts that write", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const first = harness.submit(workspace).executionId as string;
  update(harness, "a", first, { cursor: raw(1), batch: raw("a") });
  const second = suspend(harness, "a", first);

  update(harness, "a", second, {}, ["cursor"]);
  update(harness, "a", second, { batch: raw("b") });
  const third = suspend(harness, "a", second);
  assert.deepEqual(handed(harness, third), { batch: raw("b") });

  harness.restart();
  update(harness, "a", third, { other: raw(1) });
  const fourth = suspend(harness, "a", third);
  assert.deepEqual(handed(harness, fourth), { batch: raw("b"), other: raw(1) });
});

test("an attempt that reset everything is shown leaving nothing, and one that wrote nothing leaving what it found", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const first = harness.submit(workspace).executionId as string;
  update(harness, "a", first, { cursor: raw(5) });
  const second = suspend(harness, "a", first);
  const third = suspend(harness, "a", second);
  update(harness, "a", third, {}, ["cursor"]);
  const fourth = suspend(harness, "a", third);
  assert.deepEqual(handed(harness, fourth), {}, "nothing comes back from before the reset");
  harness.finish("a", fourth);

  assert.deepEqual(transition(harness, workspace, first), { before: {}, after: { cursor: 5 } });
  const untouched = { before: { cursor: 5 }, after: { cursor: 5 } };
  assert.deepEqual(transition(harness, workspace, second), untouched);
  assert.deepEqual(transition(harness, workspace, third), { before: { cursor: 5 }, after: {} });
  assert.deepEqual(transition(harness, workspace, fourth), { before: {}, after: {} });
});

test("a derived workspace starts from its base's state, and once it has its own, a later base attempt doesn't reach it", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace);
  harness.worker("b", derived);
  const { stepId, executionId: first } = harness.submit(workspace);
  update(harness, "a", first, { cursor: raw(5) });
  harness.finish("a", first);

  harness.post("rerun_step", { workspaceId: derived, stepId });
  const second = harness.executes("b").at(-1)!;
  assert.deepEqual(handed(harness, second), { cursor: raw(5) });
  update(harness, "b", second, { cursor: raw(9) });
  harness.finish("b", second);
  assert.deepEqual(transition(harness, derived, second), {
    before: { cursor: 5 },
    after: { cursor: 9 },
  });

  harness.post("rerun_step", { workspaceId: workspace, stepId });
  const third = harness.executes("a").at(-1)!;
  assert.deepEqual(handed(harness, third), { cursor: raw(5) });
  update(harness, "a", third, { cursor: raw(7) });
  harness.finish("a", third);

  harness.restart();
  harness.post("rerun_step", { workspaceId: derived, stepId });
  assert.deepEqual(handed(harness, harness.executes("b").at(-1)!), { cursor: raw(9) });
});

test("resetting a name that was never set gives a derived workspace state of its own", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace);
  harness.worker("b", derived);
  const { stepId, executionId: first } = harness.submit(workspace);
  update(harness, "a", first, { cursor: raw(5) });
  harness.finish("a", first);

  harness.post("rerun_step", { workspaceId: derived, stepId });
  const second = harness.executes("b").at(-1)!;
  update(harness, "b", second, {}, ["ghost"]);
  harness.finish("b", second);

  harness.post("rerun_step", { workspaceId: workspace, stepId });
  const third = harness.executes("a").at(-1)!;
  update(harness, "a", third, { cursor: raw(7) });
  harness.finish("a", third);

  harness.post("rerun_step", { workspaceId: derived, stepId });
  assert.deepEqual(handed(harness, harness.executes("b").at(-1)!), { cursor: raw(5) });
});

test("checkpoints are handed on across suspensions and losing memory, and a reset stays reset", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const first = harness.submit(workspace).executionId as string;
  const [run, step] = first.split(":");
  const attempt = (n: number) => `${run}:${step}:${n}`;
  assert.deepEqual(handed(harness, first), {});

  harness.call("a", 1, "checkpoint_update", [
    first, { cursor: ["raw", 1, []], batch: ["raw", "a", []] }, [],
  ]);
  // Answered once it's applied, which is what a worker's flush waits for.
  assert.deepEqual(harness.answer("a", 1), { value: null });
  harness.message("a", "suspend", [first, null]);
  harness.message("a", "notify_terminated", [[first]]);
  harness.call("a", 2, "checkpoint_update", [first, { cursor: ["raw", 999, []] }, []]);
  assert.equal(harness.sent.at(-1)!.frame[2], "execution_completed");

  harness.restart();
  assert.deepEqual(handed(harness, attempt(2)), {
    cursor: ["raw", 1, []],
    batch: ["raw", "a", []],
  });
  harness.call("a", 3, "checkpoint_update", [attempt(2), {}, ["cursor"]]);
  harness.message("a", "suspend", [attempt(2), null]);
  harness.message("a", "notify_terminated", [[attempt(2)]]);

  harness.restart();
  assert.deepEqual(handed(harness, attempt(3)), { batch: ["raw", "a", []] });
  harness.message("a", "suspend", [attempt(3), null]);
  harness.message("a", "notify_terminated", [[attempt(3)]]);
  assert.deepEqual(handed(harness, attempt(4)), { batch: ["raw", "a", []] });

  assert.deepEqual(transition(harness, workspace, first), {
    before: {},
    after: { cursor: 1, batch: "a" },
  });
  assert.deepEqual(transition(harness, workspace, attempt(2)), {
    before: { cursor: 1, batch: "a" },
    after: { batch: "a" },
  });
});

test("a retry, and each iteration of a recurrent step, is handed what the attempt before it left", () => {
  const { harness, workspace } = setup();
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  harness.worker("a", workspace);
  const flaky = harness.submit(workspace, "ok", { retries }).executionId as string;
  update(harness, "a", flaky, { progress: raw(17) });
  harness.fail("a", flaky, { type: "RuntimeError", message: "transient" });
  assert.equal(harness.executes("a").at(-1), attemptOf(flaky, 2));
  assert.deepEqual(handed(harness, attemptOf(flaky, 2)), { progress: raw(17) });
  harness.finish("a", attemptOf(flaky, 2));

  const ticker = harness.submit(workspace, "ok", { recurrent: true }).executionId as string;
  const seen = [];
  for (const n of [1, 2, 3]) {
    const id = attemptOf(ticker, n);
    harness.restart();
    seen.push(handed(harness, id));
    update(harness, "a", id, { count: raw(n) });
    harness.finish("a", id, null);
  }
  assert.deepEqual(seen, [{}, { count: raw(1) }, { count: raw(2) }]);
});

test("checkpoints belong to their step: another step of the run, and the same target in another run, start from nothing", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  update(harness, "a", root, { cursor: raw(1) });
  const child = harness.child("a", root, "child");
  assert.deepEqual(handed(harness, child), {});
  update(harness, "a", child, { other: raw(2) });
  harness.finish("a", child);
  const resumed = suspend(harness, "a", root);
  assert.deepEqual(handed(harness, resumed), { cursor: raw(1) });
  harness.finish("a", resumed);

  harness.restart();
  const again = harness.submit(workspace).executionId as string;
  assert.deepEqual(handed(harness, again), {});
});

test("falsy values, null among them, are handed on as they were written, and only a reset takes a name away", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const falsy = { zero: raw(0), empty: raw(""), no: raw(false), none: raw([]), nothing: raw(null) };
  const first = harness.submit(workspace).executionId as string;
  update(harness, "a", first, falsy);
  const second = suspend(harness, "a", first);
  assert.deepEqual(handed(harness, second), falsy);
  assert.deepEqual(transition(harness, workspace, first).after, {
    zero: 0, empty: "", no: false, none: [], nothing: null,
  });

  update(harness, "a", second, { zero: raw(null) }, ["nothing"]);
  const third = suspend(harness, "a", second);
  const { nothing: _, ...rest } = falsy;
  assert.deepEqual(handed(harness, third), { ...rest, zero: raw(null) });
});

test("checkpoints come back with an archived run, a derived workspace's reset of everything included", () => {
  const { harness, workspace } = coldSetup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace);
  harness.worker("b", derived);
  const { runId: run, stepId, executionId: first } = harness.submit(workspace);
  update(harness, "a", first, { cursor: raw(7), batch: raw("a") });
  const second = suspend(harness, "a", first);
  update(harness, "a", second, {}, ["batch"]);
  harness.finish("a", second);

  const archive = () => {
    harness.rotate();
    harness.settle();
    harness.restart();
    assert.ok(coldState(harness, run).archived);
  };
  const rerun = (workspaceId: string, conn: string) => {
    harness.post("rerun_step", { workspaceId, stepId });
    return harness.executes(conn).at(-1)!;
  };
  archive();
  const third = rerun(workspace, "a");
  assert.deepEqual(handed(harness, third), { cursor: raw(7) });
  harness.finish("a", third);

  const fourth = rerun(derived, "b");
  assert.deepEqual(handed(harness, fourth), { cursor: raw(7) });
  update(harness, "b", fourth, {}, ["cursor"]);
  harness.finish("b", fourth);
  archive();
  assert.deepEqual(handed(harness, rerun(derived, "b")), {}, "the reset still hides the base's state");
  harness.finish("b", harness.executes("b").at(-1)!);
  assert.deepEqual(handed(harness, rerun(workspace, "a")), { cursor: raw(7) });
});
