// A project on hold, and the limits a project can be given.

import assert from "node:assert/strict";
import { test } from "node:test";
import { Harness, setup } from "./harness.ts";

const HOLD = { reason: "quota_exceeded" };

function parent(harness: Harness, workspace: string): string {
  harness.worker("a", workspace, ["ok", "child"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 0]);
  return harness.submit(workspace).executionId as string;
}

function request(harness: Harness, name: string, body: unknown) {
  const reply = harness.http({
    method: "POST",
    path: `/api/${name}`,
    query: {},
    headers: {},
    body: JSON.stringify(body),
  });
  return { status: reply.status, body: reply.body ? JSON.parse(reply.body) : null };
}

function discover(harness: Harness) {
  const reply = harness.http({ method: "GET", path: "/api/discover", query: {}, headers: {}, body: "" });
  return JSON.parse(reply.body!);
}

// What the queue shows holding back each execution.
function dependencies(harness: Harness, workspace: string, id: string) {
  return harness.get(`workspaces/${workspace}/queue`)[id].dependencies;
}

// The error a worker's request was answered with, and what came with it.
function refused(harness: Harness, conn: string, id: number) {
  const frame = harness.sent.find((s) => s.conn === conn && s.frame[0] === 3 && s.frame[1] === id);
  return frame?.frame.slice(2);
}

test("on hold, what's running finishes and what it submits waits, but no new run is taken", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const { stepId } = harness.submit(workspace);
  assert.equal(discover(harness).hold, null);

  harness.engine.setHold(HOLD);
  assert.deepEqual(discover(harness).hold, HOLD);
  const run = { workspaceId: workspace, module: "test", target: "ok", arguments: [] };
  const held = { status: 403, body: { error: "held", details: HOLD } };
  assert.deepEqual(request(harness, "submit_workflow", run), held);
  assert.deepEqual(request(harness, "rerun_step", { workspaceId: workspace, stepId }), held);

  // A step of what's running is taken, and waits, and says why.
  const child = harness.child("a", 1, root, "child", []);
  assert.ok(!harness.executes("a").includes(child));
  assert.deepEqual(dependencies(harness, workspace, child), [{ type: "hold", ...HOLD }]);
  // What's running isn't waiting for anything.
  assert.deepEqual(dependencies(harness, workspace, root), []);

  harness.finish("a", root);
  assert.equal(harness.execution(workspace, root).result.type, "value");
  // Anything else is as it was.
  assert.equal(request(harness, "pause_workspace", { workspaceId: workspace }).status, 204);
  assert.equal(request(harness, "resume_workspace", { workspaceId: workspace }).status, 204);
  assert.ok(!harness.executes("a").includes(child));

  harness.engine.setHold(null);
  assert.ok(harness.executes("a").includes(child));
  assert.equal(discover(harness).hold, null);
  assert.equal(request(harness, "submit_workflow", run).status, 200);
});

test("a hold is the host's to keep: an engine built without it gives out what was waiting", () => {
  const { harness, workspace } = setup();
  const { executionId } = harness.submit(workspace);

  const held = new Harness(false, { hold: HOLD }, harness.sql);
  assert.deepEqual(discover(held).hold, HOLD);
  held.worker("a", workspace);
  assert.deepEqual(held.executes("a"), []);

  const released = new Harness(false, {}, harness.sql);
  assert.equal(discover(released).hold, null);
  released.worker("b", workspace);
  assert.deepEqual(released.executes("b"), [executionId]);
});

test("an engine started on hold lets what was running submit and finish, and gives out what it submitted once started without", () => {
  const { harness, workspace } = setup();
  const session = harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const { runId, executionId: root } = harness.submit(workspace);

  const held = new Harness(false, { hold: { reason: "maintenance" } }, harness.sql);
  held.reconnect("a", workspace, session);
  const child = held.child("a", root, "child");
  assert.deepEqual(held.executes("a"), []);
  assert.deepEqual(dependencies(held, workspace, child), [{ type: "hold", reason: "maintenance" }]);
  const refused = { status: 403, body: { error: "held", details: { reason: "maintenance" } } };
  const run = { workspaceId: workspace, module: "test", target: "ok", arguments: [] };
  assert.deepEqual(held.request("submit_workflow", run), refused);
  assert.deepEqual(held.request("rerun_step", { workspaceId: workspace, stepId: `${runId}:1` }), refused);
  held.finish("a", root, "done");
  assert.equal(held.result(workspace, runId).value.data, "done");
  assert.deepEqual(held.executes("a"), []);

  const released = new Harness(false, {}, harness.sql);
  released.reconnect("a", workspace, session);
  assert.deepEqual(released.executes("a"), [child]);
  const { executionId } = released.submit(workspace);
  assert.deepEqual(released.executes("a"), [child, executionId]);
});

test("a queue's reason for waiting comes and goes with the hold, for whoever's watching", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const queue = harness.subscribe("t", 1, `workspaces/${workspace}/queue`);
  harness.engine.setHold(HOLD);
  const child = harness.child("a", 1, root, "child", []);
  assert.deepEqual(queue()[child].dependencies, [{ type: "hold", ...HOLD }]);

  // Another reason is another hold.
  harness.engine.setHold({ reason: "maintenance" });
  assert.deepEqual(queue()[child].dependencies, [{ type: "hold", reason: "maintenance" }]);

  harness.engine.setHold(null);
  assert.deepEqual(queue()[child].dependencies, []);
  assert.ok(harness.executes("a").includes(child));
});

test("on hold, a result that needs no worker is still had", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const cache = { params: true, max_age_ms: null, namespace: null, version: null };
  const args = [["raw", 1, []]];
  harness.finish("a", harness.child("a", 1, root, "child", args, { cache }), 3);

  harness.engine.setHold(HOLD);
  const cached = harness.child("a", 2, root, "child", args, { cache });
  assert.equal(harness.execution(workspace, cached).completion.kind, "cached");
});

test("what's waiting on a hold doesn't keep a project awake, and a pool launches nothing for it", () => {
  const harness = new Harness(false, { launcherTypes: ["process"] });
  const { id: workspace } = harness.post("create_workspace", { name: "default" });
  harness.post("create_pool", {
    workspaceId: workspace,
    poolName: "p",
    pool: { modules: ["other"], launcher: { type: "process", directory: "/tmp" } },
  });
  harness.worker("a", workspace);
  const launches = () => harness.launcherCalls.filter((call) => call.type === "launch").length;

  // Their time comes while it's on hold.
  const delayed = (module: string) =>
    harness.post("submit_workflow", {
      workspaceId: workspace,
      module,
      target: "ok",
      arguments: [],
      delayMs: 1000,
    }).executionId as string;
  const direct = delayed("test");
  delayed("other");
  harness.engine.setHold(HOLD);
  harness.advance(1000);
  assert.deepEqual(harness.executes("a"), []);
  assert.equal(launches(), 0);
  assert.equal(harness.engine.quiescent(), true);

  harness.engine.setHold(null);
  assert.deepEqual(harness.executes("a"), [direct]);
  assert.equal(launches(), 1);
});

test("a run can have only so many steps, and the execution that asks for one more is told", () => {
  const harness = new Harness(false, { limits: { runSteps: 3 } });
  const { id: workspace } = harness.post("create_workspace", { name: "default" });
  const root = parent(harness, workspace);
  harness.child("a", 1, root, "child", [["raw", 1, []]]);
  const memo = harness.child("a", 2, root, "child", [["raw", 2, []]], { memo: true });

  harness.call("a", 3, "submit", ["test", "child", "task", [], root, null, null, null, null, null, 0, null]);
  assert.equal(harness.reply("a", 3), undefined);
  assert.deepEqual(refused(harness, "a", 3), ["limit_exceeded", { limit: "runSteps", max: 3 }]);
  assert.deepEqual(harness.closes, []);

  // A step it already has isn't one more.
  assert.equal(harness.child("a", 4, root, "child", [["raw", 2, []]], { memo: true }), memo);
  // Nor is a run of its own a step of this one.
  assert.equal(harness.submit(workspace).stepId.endsWith(":1"), true);
});

test("only so much can be waiting for a worker, whoever asks for more", () => {
  const harness = new Harness(false, { limits: { queued: 2 } });
  const { id: workspace } = harness.post("create_workspace", { name: "default" });
  const root = parent(harness, workspace);
  // Nothing hosts these, so they wait.
  const run = { workspaceId: workspace, module: "test", target: "unhosted", arguments: [] };
  const first = request(harness, "submit_workflow", run);
  assert.equal(first.status, 200);
  harness.child("a", 1, root, "unhosted", []);

  const full = { limit: "queued", max: 2 };
  assert.deepEqual(request(harness, "submit_workflow", run), {
    status: 429,
    body: { error: "limit_exceeded", details: full },
  });
  harness.call("a", 2, "submit", ["test", "unhosted", "task", [], root, null, null, null, null, null, 0, null]);
  assert.deepEqual(refused(harness, "a", 2), ["limit_exceeded", full]);
  // Even what a worker would take straight away, as it isn't known that one would.
  harness.call("a", 3, "submit", ["test", "child", "task", [], root, null, null, null, null, null, 0, null]);
  assert.deepEqual(refused(harness, "a", 3), ["limit_exceeded", full]);

  // One fewer waiting is room for one more.
  harness.post("cancel_execution", { workspaceId: workspace, executionId: first.body.executionId });
  assert.equal(request(harness, "submit_workflow", run).status, 200);
});

test("only so many workers can be connected, though one with work is always let back in", () => {
  const harness = new Harness(false, { limits: { workers: 1 } });
  const { id: workspace } = harness.post("create_workspace", { name: "default" });
  const session = harness.worker("a", workspace);
  const { executionId } = harness.submit(workspace);
  assert.deepEqual(harness.executes("a"), [executionId]);

  harness.worker("b", workspace);
  assert.deepEqual(harness.closes, [{ conn: "b", reason: "limit_exceeded" }]);

  // The same worker on a new connection isn't another.
  harness.reconnect("a2", workspace, session);
  assert.deepEqual(harness.closes.at(-1), { conn: "a", reason: "replaced" });

  // Its place is taken while it's away, and it comes back to its work regardless.
  harness.disconnect("a2");
  harness.worker("c", workspace);
  harness.reconnect("a3", workspace, session);
  assert.equal(harness.closes.length, 2);
  assert.equal(harness.engine.connected, 2);
  harness.finish("a3", executionId);
  assert.equal(harness.execution(workspace, executionId).result.type, "value");
});
