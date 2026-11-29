// What a run's topics show of it: the tree from its initial step, an execution
// opened from somewhere else in it, a group's members and every step's structure,
// each kept up to date as the run moves on.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, setup } from "./harness.ts";

// 1 (running)
// ├─ 2 (completed)
// └─ group 0 "batch": 3 (running) ─ 6 (assigning)
//                     4 (errored)
//                     5 (assigning)
//
// Nothing runs "elsewhere" until a worker for it connects.
function fixture() {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child", "leaf"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child", "leaf"] } }, 0]);
  const root = harness.submit(workspace).executionId as string;
  const run = root.split(":")[0]!;
  const id = (step: number, attempt = 1) => `${run}:${step}:${attempt}`;
  const done = harness.child("a", 1, root, "leaf", []);
  harness.finish("a", done);
  harness.message("a", "register_group", [root, 0, "batch", 0]);
  const member = (n: number, target: string) =>
    harness.child("a", n, root, target, [["raw", n, []]], { group: 0, memo: true });
  member(3, "child");
  member(4, "child");
  harness.message("a", "put_error", [id(4), ["Boom", "failed", []]]);
  harness.message("a", "notify_terminated", [[id(4)]]);
  member(5, "elsewhere");
  harness.child("a", 6, id(3), "elsewhere", []);
  const base = `workspaces/${workspace}/runs/${run}`;
  return { harness, workspace, run, root, id, base };
}

// Subscribes to topics, and checks that what each holds is what it would be
// built as afresh.
function watching(harness: Harness, paths: string[]) {
  const held = paths.map((path, channel) => harness.subscribe("t", 100 + channel, path));
  return (when: string) =>
    paths.map((path, i) => {
      const value = held[i]!();
      assert.deepEqual(value, harness.get(path), `${path}, ${when}`);
      return value;
    });
}

const keys = (value: object) => Object.keys(value).sort();

const statuses = (counts: Partial<Record<string, number>>) => ({
  assigning: 0, running: 0, completed: 0, errored: 0, aborted: 0, suspended: 0, ...counts,
});

test("a run shows its latest tree, each group collapsed to its first member and the rest counted", () => {
  const { harness, workspace, run, id, base } = fixture();
  const steps = harness.get(base).steps;
  assert.deepEqual(keys(steps), [1, 2, 3, 6].map((n) => `${run}:${n}`));
  assert.deepEqual(keys(steps[`${run}:1`].attempts), ["1"]);
  const execution = steps[`${run}:1`].executions["1"];
  assert.deepEqual(execution.children, [
    { stepId: `${run}:2`, attempt: 1, groupId: null },
    { stepId: `${run}:3`, attempt: 1, groupId: 0 },
  ]);
  assert.deepEqual(execution.groups["0"], {
    name: "batch",
    concurrency: 0,
    members: { total: 3, byStatus: statuses({ assigning: 1, running: 1, errored: 1 }) },
  });
  const attempt = steps[`${run}:3`].attempts["1"];
  assert.equal(typeof attempt.createdAt, "number");
  assert.equal(typeof attempt.assignedAt, "number");
  assert.deepEqual(attempt, {
    executionId: id(3),
    workspaceId: workspace,
    createdAt: attempt.createdAt,
    executeAfter: null,
    assignedAt: attempt.assignedAt,
    completedAt: null,
    completion: null,
  });
});

test("a group member's status is its whole branch's, and its group lists them in order", () => {
  const { harness, workspace, run, root, id, base } = fixture();
  const check = watching(harness, [base, `${base}/executions/${root}/groups/0`]);
  const members = (when: string) => {
    const [value, group] = check(when);
    const listed = group.order.map((step: string) => [step, group.members[step].status]);
    return { byStatus: value.steps[`${run}:1`].executions["1"].groups["0"].members.byStatus, listed };
  };
  assert.deepEqual(members("at first").listed, [
    [`${run}:3`, "running"],
    [`${run}:4`, "errored"],
    [`${run}:5`, "assigning"],
  ]);

  // Done itself, but with a child still waiting.
  harness.finish("a", id(3));
  harness.finish("a", root);
  assert.deepEqual(members("with the first member done").listed[0], [`${run}:3`, "assigning"]);

  harness.worker("b", workspace, ["elsewhere"]);
  harness.finish("b", id(6));
  harness.finish("b", id(5));
  const { byStatus, listed } = members("once everything's done");
  assert.deepEqual(byStatus, statuses({ completed: 2, errored: 1 }));
  assert.deepEqual(listed.map(([, status]: string[]) => status), ["completed", "errored", "completed"]);
});

test("a new child is shown under a shown execution, and only counted under a collapsed group", () => {
  const { harness, run, root, id, base } = fixture();
  const check = watching(harness, [base, `${base}/steps`, `${base}/executions/${root}/groups/0`]);
  harness.child("a", 7, id(3), "leaf", []);
  let [value] = check("with a child of the first member");
  assert.deepEqual(value.steps[`${run}:3`].executions["1"].children.map((c: any) => c.stepId), [
    `${run}:6`,
    `${run}:7`,
  ]);
  harness.child("a", 8, root, "child", [["raw", 8, []]], { group: 0 });
  [value] = check("with another member");
  assert.ok(!(`${run}:8` in value.steps));
  assert.equal(value.steps[`${run}:1`].executions["1"].groups["0"].members.total, 4);
});

test("a memo hit under a shown execution brings a group member into view, opened through it", () => {
  const { harness, run, root, base } = fixture();
  harness.now += 1;
  const leaf = harness.child("a", 7, root, "leaf", []);
  const member = `${run}:5:1`;
  const check = watching(harness, [base, `${base}/executions/${member}`]);
  assert.equal(harness.child("a", 8, leaf, "elsewhere", [["raw", 5, []]], { memo: true }), member);
  const [value, opened] = check("after the memo hit");
  assert.ok(`${run}:5` in value.steps);
  // Its most recent parent is the leaf, which is in the default view.
  assert.equal(opened.root, null);
  assert.equal(opened.parent, null);
});

test("input responses reach the executions that asked and those waiting on them", () => {
  const { harness, run, root, id, base } = fixture();
  const check = watching(harness, [base]);
  harness.call("a", 7, "submit_input", [id(3), "Pick?", {}, null, "k", "Pick", null, null, null]);
  const input = harness.reply("a", 7)[2] as string;
  harness.call("a", 8, "select", [[{ type: "input", id: input }], root, null, true, false]);
  let [value] = check("once it's asked");
  assert.deepEqual(value.steps[`${run}:3`].executions["1"].inputs, {
    [input]: { title: "Pick", status: null },
  });
  assert.equal(value.steps[`${run}:1`].executions["1"].dependencies[input].status, null);

  harness.post("respond_input", { inputId: input, value: "a" });
  [value] = check("once it's answered");
  assert.equal(value.steps[`${run}:3`].executions["1"].inputs[input].status, "value");
  assert.equal(value.steps[`${run}:1`].executions["1"].dependencies[input].status, "value");

  // Asked again, it comes with its answer.
  harness.call("a", 9, "submit_input", [root, "Pick?", {}, null, "k", "Pick", null, null, null]);
  assert.equal(harness.reply("a", 9)[2], input);
  [value] = check("once it's asked again");
  assert.equal(value.steps[`${run}:1`].executions["1"].inputs[input].status, "value");
});

test("the steps topic carries every step, with all its attempts and children, and no detail", () => {
  const { harness, run, base } = fixture();
  const steps = harness.get(`${base}/steps`).steps;
  assert.deepEqual(keys(steps), [1, 2, 3, 4, 5, 6].map((n) => `${run}:${n}`));
  const root = steps[`${run}:1`];
  assert.deepEqual(
    root.attempts["1"].children.map((c: any) => [c.stepId, c.groupId]),
    [[`${run}:2`, null], [`${run}:3`, 0], [`${run}:4`, 0], [`${run}:5`, 0]],
  );
  assert.equal(root.attempts["1"].completion, null);
  assert.ok(!("executions" in root));
  assert.ok(!("arguments" in root));
});

test("an execution in the default view opens nothing, and one that isn't there isn't found", () => {
  const { harness, id, base } = fixture();
  for (const execution of [id(2), id(6)]) {
    const opened = harness.get(`${base}/executions/${execution}`);
    assert.equal(opened.root, null);
    assert.equal(opened.parent, null);
  }
  assert.deepEqual(harness.get(`${base}/executions/${id(9)}`), { error: "not_found" });
});

test("a group member other than the first is opened at itself, under its group", () => {
  const { harness, run, root, id, base } = fixture();
  const opened = harness.get(`${base}/executions/${id(4)}`);
  assert.equal(opened.root, id(4));
  assert.deepEqual(opened.parent, { executionId: root, groupId: 0 });
  assert.deepEqual(keys(opened.steps), [`${run}:4`]);
});

test("a superseded attempt is opened at its step, showing what it reached", () => {
  const { harness, workspace, run, root, id, base } = fixture();
  const check = watching(harness, [base, `${base}/executions/${id(3)}`]);
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:3` });
  const [value, opened] = check("after a re-run");
  assert.deepEqual(keys(value.steps[`${run}:3`].attempts), ["1", "2"]);
  assert.deepEqual(keys(value.steps[`${run}:3`].executions), ["2"]);
  assert.ok(!(`${run}:6` in value.steps));
  assert.equal(opened.root, id(3));
  assert.deepEqual(opened.parent, { executionId: root, groupId: 0 });
  assert.deepEqual(keys(opened.steps), [`${run}:3`, `${run}:6`]);
  assert.deepEqual(keys(opened.steps[`${run}:3`].executions), ["1"]);
});

test("a re-run above an opened execution moves where it's opened up, to the attempt it was under", () => {
  const { harness, workspace, run, root, id, base } = fixture();
  harness.finish("a", root, "done");
  const check = watching(harness, [`${base}/executions/${id(4)}`]);
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:1` });
  const [opened] = check("after the root's re-run");
  assert.equal(opened.root, root);
  assert.equal(opened.parent, null);
  assert.deepEqual(keys(opened.steps), [1, 2, 4].map((n) => `${run}:${n}`));
  const execution = opened.steps[`${run}:1`].executions;
  assert.deepEqual(keys(execution), ["1"]);
  assert.equal(execution["1"].result.value.data, "done");
});

test("an opened execution keeps up as the run moves on, and a retry of it doesn't move it", () => {
  const { harness, workspace, run, id, base } = fixture();
  const check = watching(harness, [`${base}/executions/${id(5)}`]);
  harness.worker("b", workspace, ["elsewhere", "leaf"]);
  harness.child("b", 1, id(5), "leaf", []);
  let [opened] = check("with a child");
  assert.deepEqual(keys(opened.steps), [`${run}:5`, `${run}:7`]);

  harness.finish("b", id(5));
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:5` });
  [opened] = check("after a retry");
  assert.deepEqual(keys(opened.steps[`${run}:5`].executions), ["1"]);
  assert.deepEqual(keys(opened.steps[`${run}:5`].attempts), ["1", "2"]);
  assert.ok(`${run}:7` in opened.steps);
});

test("a run deferred to another's execution is shown its result, though memory was lost", () => {
  const { harness, workspace } = setup();
  const submit = () =>
    harness.post("submit_workflow", {
      workspaceId: workspace,
      module: "test",
      target: "ok",
      arguments: [],
      defer: { params: true },
    });
  const deferred = submit();
  harness.now += 10;
  const leader = submit();
  const path = `workspaces/${workspace}/runs/${deferred.runId}`;
  const held = harness.subscribe("t", 1, path);
  const execution = () => held().steps[`${deferred.runId}:1`].executions["1"];
  assert.equal(execution().completion.kind, "deferred");

  harness.restart();
  harness.worker("a", workspace);
  harness.finish("a", leader.executionId, 5);
  assert.deepEqual(held(), harness.get(path));
  assert.equal(execution().result.execution.executionId, leader.executionId);
  assert.equal(execution().result.result.value.data, 5);
});
