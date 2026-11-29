// Checkpoints: what each attempt of a step is handed, and what it leaves.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, setup } from "./harness.ts";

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
  harness.finish("a", third);

  assert.deepEqual(transition(harness, workspace, first), { before: {}, after: { cursor: 5 } });
  const untouched = { before: { cursor: 5 }, after: { cursor: 5 } };
  assert.deepEqual(transition(harness, workspace, second), untouched);
  assert.deepEqual(transition(harness, workspace, third), { before: { cursor: 5 }, after: {} });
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
