// What a run's topics show of it: the tree from its initial step, an execution
// opened from somewhere else in it, a group's members and every step's structure,
// each kept up to date as the run moves on.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, handle, inputHandle, json, raw, setup } from "./harness.ts";
import { CACHE, parent } from "./scenarios.ts";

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

test("the run topics, kept up to date, match what they'd be built as afresh", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace, ["ok", "child", "leaf"]);
  const [run] = root.split(":");
  const base = `workspaces/${workspace}/runs/${run}`;
  harness.message("a", "register_group", [root, 0, "batch", 0]);
  const items = [1, 2, 3].map((x) =>
    harness.child("a", x, root, "child", [["raw", x, []]], { group: 0 }),
  );
  const ungrouped = harness.child("a", 4, root, "leaf", []);
  const paths = [
    base,
    `${base}/steps`,
    `${base}/executions/${root}/groups/0`,
    `${base}/executions/${items[1]}`,
  ];
  const held = paths.map((path, channel) => harness.subscribe("t", channel, path));
  const check = (when: string) => {
    for (const [i, path] of paths.entries()) {
      assert.deepEqual(held[i]!(), harness.get(path), `${path}, ${when}`);
    }
  };
  check("at first");

  // Under the first member, so that a re-run of it takes it out of view.
  const grandchild = harness.child("a", 5, items[0]!, "leaf", []);
  check("with a grandchild");
  harness.restart();
  harness.finish("a", grandchild);
  harness.finish("a", items[1]!);
  harness.finish("a", items[2]!);
  harness.finish("a", ungrouped);
  harness.message("a", "put_error", [items[0], ["Boom", "failed", []]]);
  harness.message("a", "notify_terminated", [[items[0]]]);
  check("once they've finished");

  const value = harness.get(base);
  assert.deepEqual(Object.keys(value.steps).sort(), [1, 2, 5, 6].map((n) => `${run}:${n}`));
  const opened = value.steps[`${run}:1`].executions["1"];
  assert.deepEqual(opened.groups["0"].members.byStatus, {
    assigning: 0, running: 0, completed: 2, errored: 1, aborted: 0, suspended: 0,
  });
  assert.equal(harness.get(paths[3]!).root, items[1]);
  assert.deepEqual(Object.keys(harness.get(paths[3]!).steps), [`${run}:3`]);

  const { attempt } = harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:2` });
  assert.equal(attempt, 2);
  check("after a re-run");
  assert.deepEqual(Object.keys(harness.get(base).steps).sort(), [1, 2, 5].map((n) => `${run}:${n}`));
  harness.restart();
  harness.finish("a", `${run}:2:2`);
  harness.finish("a", root);
  check("once it's all done");
  const group = harness.get(paths[2]!);
  assert.deepEqual(
    group.order.map((id: string) => group.members[id].status),
    ["completed", "completed", "completed"],
  );
  assert.equal(group.members[`${run}:2`].attempt, 2);
});

// The session of the one worker in the run below, which is where everything
// that's been given to a worker ran: one someone started, so no pool's.
const SESSION = { createdBy: null, id: "f38Y2qrn6XRF", poolName: null, workerId: null };

// A run with a bit of everything, so that every field a step or an execution
// can have is filled in somewhere: arguments, an asset, a checkpoint, a stream
// and its consumer, a metric, an answered input, a catalog version published
// and read, a group whose first member failed and is to be retried, and a
// cached, memoised, limited child with a result. Each topic is subscribed to as
// soon as there's something to see, and read as it's been kept up to date,
// checked against what it would be built as afresh. Ids are from a seed.
function everything() {
  const { harness, workspace } = setup({}, { seed: 1 });
  harness.worker("a", workspace, ["main", "item", "leaf", "reader"], { concurrency: 0, provides: { gpu: ["a100"] } });
  const { runId: run, executionId: root } = harness.submit(workspace, "main", {
    arguments: [json({ x: 1 })],
    requires: { gpu: ["a100"] },
  });
  const base = `workspaces/${workspace}/runs/${run}`;
  const paths: Record<string, string> = { run: base, steps: `${base}/steps` };
  const held: Record<string, () => any> = {};
  const watch = (name: string, path: string) => {
    paths[name] = path;
    held[name] = harness.subscribe("t", Object.keys(held).length, path);
  };
  watch("run", paths.run!);
  watch("steps", paths.steps!);

  harness.now += 1;
  harness.call("a", "put_asset", [root, "data", { "a.csv": ["a".repeat(64), 3, { rows: 1 }] }]);
  harness.message("a", "register_group", [root, 0, "batch", 1]);
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  const first = harness.child("a", root, "item", [raw(1)], { group: 0, retries });
  harness.child("a", root, "item", [raw(2)], { group: 0 });
  watch("group", `${base}/executions/${root}/groups/0`);
  watch("execution", `${base}/executions/${first}`);
  harness.now += 1;
  harness.fail("a", first, { type: "ValueError", message: "bad", frames: [["main.py", 3, "go", "raise"]] });
  harness.advance(0);

  harness.now += 1;
  harness.call("a", "checkpoint_update", [root, { cursor: raw(5) }, []]);
  const stream = harness.registerStream("a", root, 0, { buffer: 2 }).id;
  harness.message("a", "stream_append", [root, 0, 0, raw("x")]);
  harness.message("a", "define_metric", [root, "loss", { scale: "ratio", lower: 0 }]);
  const leaf = harness.child("a", root, "leaf", [raw(null)], {
    cache: CACHE,
    memo: true,
    concurrency: { limit: 1, key: null },
    timeoutMs: 5000,
    requires: { gpu: ["a100"] },
  });
  harness.finish("a", leaf, 42);
  harness.select("a", root, [handle(leaf)]);
  const reader = harness.child("a", root, "reader", []);
  harness.message("a", "stream_subscribe", [1, reader, stream, 0, null, 10]);

  harness.now += 1;
  const input = harness.input("a", root, { title: "Name" });
  harness.select("a", root, [inputHandle(input)]);
  harness.post("respond_input", { inputId: input, value: "Alice" });
  harness.catalogPublish("a", root, "m/x", raw(1));
  harness.catalogGet("a", reader, "m/x");

  return (name: string) => {
    const value = held[name]!();
    assert.deepEqual(value, harness.get(paths[name]!), name);
    return value;
  };
}

test("a run topic shows every field of the steps in its latest tree, and the detail of each step's latest attempt", () => {
  const read = everything();
  assert.deepEqual(read("run"), {
    createdAt: 1000000,
    createdBy: null,
    parent: null,
    requires: { gpu: ["a100"] },
    steps: {
      "RlNj:1": {
        arguments: [{ type: "raw", data: { type: "dict", items: ["x", 1] }, references: [] }],
        attempts: {
          "1": {
            assignedAt: 1000000,
            completedAt: null,
            completion: null,
            createdAt: 1000000,
            executeAfter: null,
            executionId: "RlNj:1:1",
            workspaceId: "W3cS",
          },
        },
        cacheConfig: null,
        cacheKey: null,
        concurrency: null,
        createdAt: 1000000,
        executions: {
          "1": {
            assignedAt: 1000000,
            completedAt: null,
            completion: null,
            createdAt: 1000000,
            executeAfter: null,
            executionId: "RlNj:1:1",
            workspaceId: "W3cS",
            assets: {
              AJ3jDD8pQsMDJlmLn: {
                name: "data",
                totalCount: 1,
                totalSize: 3,
                entry: {
                  path: "a.csv",
                  blobKey: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                  size: 3,
                  metadata: { rows: 1 },
                },
              },
            },
            checkpoints: {
              before: {},
              after: { cursor: { type: "raw", data: 5, references: [] } },
            },
            children: [
              { stepId: "RlNj:2", attempt: 1, groupId: 0 },
              { stepId: "RlNj:4", attempt: 1, groupId: null },
              { stepId: "RlNj:5", attempt: 1, groupId: null },
            ],
            createdBy: null,
            dependencies: {
              "RlNj:4:1": {
                type: "result",
                execution: { executionId: "RlNj:4:1", module: "test", target: "leaf" },
                pending: false,
              },
              "RlNj/i1": {
                type: "input",
                inputId: "RlNj/i1",
                title: "Name",
                status: "value",
                pending: false,
              },
            },
            groups: {
              "0": {
                name: "batch",
                concurrency: 1,
                members: {
                  total: 2,
                  byStatus: {
                    assigning: 1,
                    running: 1,
                    completed: 0,
                    errored: 0,
                    aborted: 0,
                    suspended: 0,
                  },
                },
              },
            },
            inputs: { "RlNj/i1": { title: "Name", status: "value" } },
            metrics: {
              loss: {
                group: null,
                groupUnits: null,
                groupLower: null,
                groupUpper: null,
                scale: "ratio",
                units: null,
                progress: false,
                lower: 0,
                upper: null,
              },
            },
            published: {
              "m/x@1": {
                path: "m/x",
                number: 1,
                sequence: 1,
                value: { type: "raw", data: 1, references: [] },
                createdAt: 1000004,
                workspaceId: "W3cS",
                publishedBy: "RlNj:1:1",
                createdBy: null,
              },
            },
            result: null,
            resultAt: null,
            session: SESSION,
          },
        },
        group: null,
        memoKey: null,
        module: "test",
        parentId: null,
        recurrent: false,
        requires: { gpu: ["a100"] },
        retries: null,
        stepNumber: 1,
        streams: {
          "0": {
            id: "RlNj:1_0",
            index: 0,
            position: 0,
            workspaceId: "W3cS",
            buffer: 2,
            timeoutMs: null,
            openedAt: 1000003,
            attempts: [1],
            closedAt: null,
            closedBy: null,
            reason: null,
            error: null,
          },
        },
        target: "main",
        timeoutMs: 0,
        type: "workflow",
      },
      "RlNj:2": {
        arguments: [{ type: "raw", data: 1, references: [] }],
        attempts: {
          "1": {
            assignedAt: 1000001,
            completedAt: 1000002,
            completion: { kind: "errored", successor: { type: "execution", id: "RlNj:2:2" } },
            createdAt: 1000001,
            executeAfter: null,
            executionId: "RlNj:2:1",
            workspaceId: "W3cS",
          },
          "2": {
            assignedAt: null,
            completedAt: null,
            completion: null,
            createdAt: 1000002,
            executeAfter: 1000002,
            executionId: "RlNj:2:2",
            workspaceId: "W3cS",
          },
        },
        cacheConfig: null,
        cacheKey: null,
        concurrency: null,
        createdAt: 1000001,
        executions: {
          "2": {
            assignedAt: null,
            completedAt: null,
            completion: null,
            createdAt: 1000002,
            executeAfter: 1000002,
            executionId: "RlNj:2:2",
            workspaceId: "W3cS",
            assets: {},
            checkpoints: { before: {}, after: {} },
            children: [],
            createdBy: null,
            dependencies: {},
            groups: {},
            inputs: {},
            metrics: {},
            published: {},
            result: null,
            resultAt: null,
            session: null,
          },
        },
        group: { limit: 1, key: "RlNj:1:1/0" },
        memoKey: null,
        module: "test",
        parentId: "RlNj:1:1",
        recurrent: false,
        requires: {},
        retries: { limit: 1, backoffMinMs: 0, backoffMaxMs: 0 },
        stepNumber: 2,
        streams: {},
        target: "item",
        timeoutMs: 0,
        type: "task",
      },
      "RlNj:4": {
        arguments: [{ type: "raw", data: null, references: [] }],
        attempts: {
          "1": {
            assignedAt: 1000003,
            completedAt: 1000003,
            completion: { kind: "succeeded", successor: null },
            createdAt: 1000003,
            executeAfter: null,
            executionId: "RlNj:4:1",
            workspaceId: "W3cS",
          },
        },
        cacheConfig: { params: true, maxAgeMs: null, namespace: null, version: null },
        cacheKey: "1e88a1e96a",
        concurrency: { limit: 1, key: "5e6f9f7a64" },
        createdAt: 1000003,
        executions: {
          "1": {
            assignedAt: 1000003,
            completedAt: 1000003,
            completion: { kind: "succeeded", successor: null },
            createdAt: 1000003,
            executeAfter: null,
            executionId: "RlNj:4:1",
            workspaceId: "W3cS",
            assets: {},
            checkpoints: { before: {}, after: {} },
            children: [],
            createdBy: null,
            dependencies: {},
            groups: {},
            inputs: {},
            metrics: {},
            published: {},
            result: {
              createdBy: null,
              type: "value",
              value: { type: "raw", data: 42, references: [] },
            },
            resultAt: 1000003,
            session: SESSION,
          },
        },
        group: null,
        memoKey: "1e88a1e96a",
        module: "test",
        parentId: "RlNj:1:1",
        recurrent: false,
        requires: { gpu: ["a100"] },
        retries: null,
        stepNumber: 4,
        streams: {},
        target: "leaf",
        timeoutMs: 5000,
        type: "task",
      },
      "RlNj:5": {
        arguments: [],
        attempts: {
          "1": {
            assignedAt: 1000003,
            completedAt: null,
            completion: null,
            createdAt: 1000003,
            executeAfter: null,
            executionId: "RlNj:5:1",
            workspaceId: "W3cS",
          },
        },
        cacheConfig: null,
        cacheKey: null,
        concurrency: null,
        createdAt: 1000003,
        executions: {
          "1": {
            assignedAt: 1000003,
            completedAt: null,
            completion: null,
            createdAt: 1000003,
            executeAfter: null,
            executionId: "RlNj:5:1",
            workspaceId: "W3cS",
            assets: {},
            checkpoints: { before: {}, after: {} },
            children: [],
            createdBy: null,
            dependencies: {
              "RlNj:1_0": {
                type: "stream",
                streamId: "RlNj:1_0",
                module: "test",
                target: "main",
                pending: false,
              },
              "m/x@1": {
                type: "catalog",
                path: "m/x",
                number: 1,
                version: {
                  path: "m/x",
                  number: 1,
                  sequence: 1,
                  value: { type: "raw", data: 1, references: [] },
                  createdAt: 1000004,
                  workspaceId: "W3cS",
                  publishedBy: "RlNj:1:1",
                  createdBy: null,
                },
                pending: false,
              },
            },
            groups: {},
            inputs: {},
            metrics: {},
            published: {},
            result: null,
            resultAt: null,
            session: SESSION,
          },
        },
        group: null,
        memoKey: null,
        module: "test",
        parentId: "RlNj:1:1",
        recurrent: false,
        requires: {},
        retries: null,
        stepNumber: 5,
        streams: {},
        target: "reader",
        timeoutMs: 0,
        type: "task",
      },
    },
  });
});

test("the steps topic shows every step's attempts and children, and nothing else", () => {
  const read = everything();
  assert.deepEqual(read("steps"), {
    steps: {
      "RlNj:1": {
        stepNumber: 1,
        module: "test",
        target: "main",
        type: "workflow",
        parentId: null,
        createdAt: 1000000,
        attempts: {
          "1": {
            assignedAt: 1000000,
            completedAt: null,
            completion: null,
            createdAt: 1000000,
            executeAfter: null,
            executionId: "RlNj:1:1",
            workspaceId: "W3cS",
            children: [
              { stepId: "RlNj:2", attempt: 1, groupId: 0 },
              { stepId: "RlNj:3", attempt: 1, groupId: 0 },
              { stepId: "RlNj:4", attempt: 1, groupId: null },
              { stepId: "RlNj:5", attempt: 1, groupId: null },
            ],
          },
        },
      },
      "RlNj:2": {
        stepNumber: 2,
        module: "test",
        target: "item",
        type: "task",
        parentId: "RlNj:1:1",
        createdAt: 1000001,
        attempts: {
          "1": {
            assignedAt: 1000001,
            completedAt: 1000002,
            completion: { kind: "errored", successor: { type: "execution", id: "RlNj:2:2" } },
            createdAt: 1000001,
            executeAfter: null,
            executionId: "RlNj:2:1",
            workspaceId: "W3cS",
            children: [],
          },
          "2": {
            assignedAt: null,
            completedAt: null,
            completion: null,
            createdAt: 1000002,
            executeAfter: 1000002,
            executionId: "RlNj:2:2",
            workspaceId: "W3cS",
            children: [],
          },
        },
      },
      "RlNj:3": {
        stepNumber: 3,
        module: "test",
        target: "item",
        type: "task",
        parentId: "RlNj:1:1",
        createdAt: 1000001,
        attempts: {
          "1": {
            assignedAt: 1000002,
            completedAt: null,
            completion: null,
            createdAt: 1000001,
            executeAfter: null,
            executionId: "RlNj:3:1",
            workspaceId: "W3cS",
            children: [],
          },
        },
      },
      "RlNj:4": {
        stepNumber: 4,
        module: "test",
        target: "leaf",
        type: "task",
        parentId: "RlNj:1:1",
        createdAt: 1000003,
        attempts: {
          "1": {
            assignedAt: 1000003,
            completedAt: 1000003,
            completion: { kind: "succeeded", successor: null },
            createdAt: 1000003,
            executeAfter: null,
            executionId: "RlNj:4:1",
            workspaceId: "W3cS",
            children: [],
          },
        },
      },
      "RlNj:5": {
        stepNumber: 5,
        module: "test",
        target: "reader",
        type: "task",
        parentId: "RlNj:1:1",
        createdAt: 1000003,
        attempts: {
          "1": {
            assignedAt: 1000003,
            completedAt: null,
            completion: null,
            createdAt: 1000003,
            executeAfter: null,
            executionId: "RlNj:5:1",
            workspaceId: "W3cS",
            children: [],
          },
        },
      },
    },
  });
});

test("a group's topic lists its members in order, each with its latest attempt, arguments and branch status", () => {
  const read = everything();
  assert.deepEqual(read("group"), {
    name: "batch",
    concurrency: 1,
    members: {
      "RlNj:2": {
        stepId: "RlNj:2",
        attempt: 2,
        module: "test",
        target: "item",
        arguments: [{ type: "raw", data: 1, references: [] }],
        status: "assigning",
        createdAt: 1000001,
      },
      "RlNj:3": {
        stepId: "RlNj:3",
        attempt: 1,
        module: "test",
        target: "item",
        arguments: [{ type: "raw", data: 2, references: [] }],
        status: "running",
        createdAt: 1000001,
      },
    },
    order: ["RlNj:2", "RlNj:3"],
  });
});

test("an execution opened from outside the latest tree shows its step with that attempt's detail, and where it hangs from", () => {
  const read = everything();
  assert.deepEqual(read("execution"), {
    root: "RlNj:2:1",
    parent: { executionId: "RlNj:1:1", groupId: 0 },
    steps: {
      "RlNj:2": {
        arguments: [{ type: "raw", data: 1, references: [] }],
        attempts: {
          "1": {
            assignedAt: 1000001,
            completedAt: 1000002,
            completion: { kind: "errored", successor: { type: "execution", id: "RlNj:2:2" } },
            createdAt: 1000001,
            executeAfter: null,
            executionId: "RlNj:2:1",
            workspaceId: "W3cS",
          },
          "2": {
            assignedAt: null,
            completedAt: null,
            completion: null,
            createdAt: 1000002,
            executeAfter: 1000002,
            executionId: "RlNj:2:2",
            workspaceId: "W3cS",
          },
        },
        cacheConfig: null,
        cacheKey: null,
        concurrency: null,
        createdAt: 1000001,
        executions: {
          "1": {
            assignedAt: 1000001,
            completedAt: 1000002,
            completion: { kind: "errored", successor: { type: "execution", id: "RlNj:2:2" } },
            createdAt: 1000001,
            executeAfter: null,
            executionId: "RlNj:2:1",
            workspaceId: "W3cS",
            assets: {},
            checkpoints: { before: {}, after: {} },
            children: [],
            createdBy: null,
            dependencies: {},
            groups: {},
            inputs: {},
            metrics: {},
            published: {},
            result: {
              createdBy: null,
              type: "error",
              error: {
                type: "ValueError",
                message: "bad",
                frames: [{ file: "main.py", line: 3, name: "go", code: "raise" }],
              },
              retry: 2,
              retryable: null,
            },
            resultAt: 1000002,
            session: SESSION,
          },
        },
        group: { limit: 1, key: "RlNj:1:1/0" },
        memoKey: null,
        module: "test",
        parentId: "RlNj:1:1",
        recurrent: false,
        requires: {},
        retries: { limit: 1, backoffMinMs: 0, backoffMaxMs: 0 },
        stepNumber: 2,
        streams: {},
        target: "item",
        timeoutMs: 0,
        type: "task",
      },
    },
  });
});

test("a metric is defined once per key, as it was first defined, with what wasn't given left empty", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace);
  const define = (key: string, definition?: object) =>
    harness.message("a", "define_metric", [executionId, key, definition]);
  define("loss", {
    group: "training", group_units: "steps", group_lower: 0, group_upper: 100,
    scale: "ratio", lower: 0, upper: 1,
  });
  define("done", { units: "items", progress: true, lower: "0" });
  define("loss");
  const empty = {
    group: null, groupUnits: null, groupLower: null, groupUpper: null,
    scale: null, units: null, progress: false, lower: null, upper: null,
  };
  const defined = {
    loss: { ...empty, group: "training", groupUnits: "steps", groupLower: 0, groupUpper: 100, scale: "ratio", lower: 0, upper: 1 },
    done: { ...empty, units: "items", progress: true },
  };
  const metrics = () => harness.topic(workspace, runId).steps[`${runId}:1`].executions["1"].metrics;
  assert.deepEqual(metrics(), defined);
  harness.finish("a", executionId);
  assert.deepEqual(metrics(), defined, "and kept once it's finished");
});
