// Requests that are malformed, refused before they change anything.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, setup } from "./harness.ts";

// A request's status and body, for a body given as it's sent.
function request(harness: Harness, name: string, body: string) {
  const reply = harness.http({ method: "POST", path: `/api/${name}`, query: {}, headers: {}, body });
  return { status: reply.status, body: reply.body ? JSON.parse(reply.body) : null };
}

const WORKFLOW = { parameters: [], waitFor: [], delayMs: 0 };

test("a manifest is checked before it's kept, and a topic that fails doesn't fail the operation", () => {
  const { harness, workspace } = setup();
  const register = (manifests: unknown) =>
    request(harness, "register_manifests", JSON.stringify({ workspaceId: workspace, manifests }));
  for (const manifests of [
    undefined,
    null,
    [],
    { test: null },
    { test: { ok: null } },
    { test: { ok: { ...WORKFLOW, parameters: "x" } } },
    { test: { ok: { ...WORKFLOW, parameters: [{}] } } },
    { test: { ok: { ...WORKFLOW, delayMs: "5" } } },
    { test: { ok: { ...WORKFLOW, waitFor: ["a"] } } },
    { test: { ok: { ...WORKFLOW, cache: { params: "x" } } } },
    { test: { ok: { ...WORKFLOW, requires: { gpu: [{}] } } } },
    { "not a module": { ok: WORKFLOW } },
    { test: { "not-a-target": WORKFLOW } },
  ]) {
    assert.equal(register(manifests).status, 400, JSON.stringify(manifests));
  }
  assert.equal(register({ test: { ok: WORKFLOW } }).status, 204);

  // One that's somehow unreadable is contained to the topics that show it.
  harness.worker("a", workspace);
  const modules = harness.subscribe("t", 1, `workspaces/${workspace}/modules`);
  assert.ok(modules().test);
  harness.sql.run("UPDATE manifest_versions SET targets = 'null'");
  const { executionId } = harness.submit(workspace);
  assert.ok(executionId);
  assert.deepEqual(harness.executes("a"), [executionId]);
  assert.ok(harness.sent.some((s) => s.conn === "t" && s.frame[0] === 0 && s.frame[1] === 1));
  harness.finish("a", executionId);
  assert.ok(harness.submit(workspace).executionId);
});

test("a request that's malformed is refused as such, not failed", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { stepId, executionId } = harness.submit(workspace);
  const status = (name: string, body: unknown) =>
    request(harness, name, typeof body === "string" ? body : JSON.stringify(body)).status;
  const run = { workspaceId: workspace, module: "test", target: "ok", arguments: [] };
  const cases: [string, unknown][] = [
    ["submit_workflow", "{"],
    ["submit_workflow", "null"],
    ["submit_workflow", "[]"],
    ["submit_workflow", { ...run, arguments: undefined }],
    ["submit_workflow", { ...run, arguments: {} }],
    ["submit_workflow", { ...run, workspaceId: [workspace] }],
    ["submit_workflow", { ...run, module: 1 }],
    ["submit_workflow", { ...run, retries: 3 }],
    ["submit_workflow", { ...run, requires: [] }],
    ["submit_workflow", { ...run, memo: "x" }],
    ["submit_workflow", { ...run, idempotencyKey: 1 }],
    ["rerun_step", { workspaceId: workspace }],
    ["rerun_step", { workspaceId: workspace, stepId: 1 }],
    ["cancel_execution", { workspaceId: workspace, executionId: [executionId] }],
    ["cancel_execution", { workspaceId: workspace }],
    ["register_manifests", { workspaceId: workspace }],
    ["archive_module", { workspaceId: workspace }],
    ["create_session", { workspaceId: { id: workspace } }],
    ["drain_worker", { workspaceId: workspace, workerId: 1 }],
    ["undrain_worker", { workspaceId: workspace, workerId: "w", poolName: 1 }],
    ["pause_workspace", { workspaceId: 1 }],
    ["get_catalog", { workspaceId: [] }],
    ["create_workspace", { name: "x", baseId: [workspace] }],
  ];
  for (const [name, body] of cases) {
    assert.equal(status(name, body), 400, `${name} ${JSON.stringify(body)}`);
  }
  // Nor is a topic socket's frame.
  harness.subscribe("t", 1, "workspaces");
  for (const frame of ["{", "null", "[2, null, null]", '[2, 2, {"a": 1}]']) {
    harness.engine.message("t", frame);
  }
  // Nothing was lost along the way.
  assert.deepEqual(harness.closes, []);
  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 2);
});

test("a delay, timeout or dependency that isn't a number is refused", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const submit = (options: object) =>
    request(
      harness,
      "submit_workflow",
      JSON.stringify({ workspaceId: workspace, module: "test", target: "ok", arguments: [], ...options }),
    );
  for (const options of [
    { delayMs: "5" },
    { delayMs: 1.5 },
    { timeoutMs: "x" },
    { waitFor: "x" },
    { waitFor: ["0"] },
  ]) {
    assert.equal(submit(options).status, 400, JSON.stringify(options));
  }
  const { count } = harness.sql.get<{ count: number }>("SELECT count(*) AS count FROM runs")!;
  assert.equal(count, 0);
  const { body } = submit({ delayMs: 5, timeoutMs: 1000, waitFor: [] });
  harness.advance(5);
  assert.deepEqual(harness.executes("a"), [body.executionId]);
});
