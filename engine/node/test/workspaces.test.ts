// Workspaces: pausing one, re-running in one that inherits from another, and
// archiving one.

import assert from "node:assert/strict";
import { test } from "node:test";
import { setup } from "./harness.ts";
import { CACHE, parent } from "./scenarios.ts";

test("a pause holds everything back across a restart, and a resume looks again", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const args = [["raw", 1, []]];
  harness.finish("a", harness.child("a", 1, root, "child", args, { cache: CACHE }), 3);

  harness.post("pause_workspace", { workspaceId: workspace });
  harness.restart();
  const cached = harness.child("a", 2, root, "child", args, { cache: CACHE });
  const spawn = harness.child("a", 3, root, "child", [], { type: "workflow" });
  const plain = harness.submit(workspace).executionId as string;
  assert.equal(harness.execution(workspace, cached).completion, null);
  assert.equal(harness.execution(workspace, spawn).result, null);
  assert.ok(!harness.executes("a").includes(plain));

  harness.restart();
  harness.post("resume_workspace", { workspaceId: workspace });
  assert.equal(harness.execution(workspace, cached).completion.kind, "cached");
  assert.equal(harness.execution(workspace, spawn).completion.kind, "spawned");
  assert.ok(!harness.executes("a").includes(spawn));
  assert.ok(harness.executes("a").includes(plain));
});

test("a re-run in a derived workspace goes to its own worker, and stays out of the base's view of the run", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace);
  const { runId, stepId, executionId } = harness.submit(workspace);
  harness.finish("a", executionId);

  harness.worker("b", derived);
  const { attempt } = harness.post("rerun_step", { workspaceId: derived, stepId });
  assert.equal(attempt, 2);
  assert.deepEqual(Object.keys(harness.topic(workspace, runId).steps[stepId].attempts), ["1"]);
  assert.deepEqual(Object.keys(harness.topic(derived, runId).steps[stepId].attempts), ["1", "2"]);
  assert.deepEqual(harness.executes("a"), [executionId], "the base's worker isn't given it");
  assert.deepEqual(harness.executes("b"), [`${stepId}:2`]);
  harness.finish("b", `${stepId}:2`, "derived");
  assert.equal(harness.result(derived, runId).value.data, "derived");
  assert.equal(harness.result(workspace, runId).value.data, 1, "the base keeps its own");
  const { id: sibling } = harness.post("create_workspace", { name: "sibling" });
  const refused = harness.post("rerun_step", { workspaceId: sibling, stepId });
  assert.deepEqual(refused.details, { workspaceId: "invalid" });
  assert.equal(harness.post("rerun_step", { workspaceId: derived, stepId: `${runId}:9` }).error, "not_found");
  for (const malformed of [runId, `${runId}:0`, `${runId}:x`, `${stepId}:1`]) {
    const refused = harness.post("rerun_step", { workspaceId: derived, stepId: malformed });
    assert.deepEqual(refused.details, { stepId: "invalid" });
  }
});

test("archiving a workspace ends what's in it, and needs nothing to build on it", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  const refused = harness.post("archive_workspace", { workspaceId: workspace });
  assert.deepEqual(refused.details, { workspaceId: "has_dependencies" });

  assert.deepEqual(harness.request("create_workspace", { name: "derived" }), {
    status: 400,
    body: { error: "bad_request", details: { name: "exists" } },
  });
  harness.worker("a", derived);
  const { executionId } = harness.submit(derived);
  harness.post("archive_workspace", { workspaceId: derived });
  assert.ok(harness.closes.some((c) => c.reason === "workspace_not_found"));
  assert.equal(harness.submit(derived).error, "not_found");
  harness.restart();
  assert.equal(harness.sql.get<{ kind: string }>(
    "SELECT completion_kind AS kind FROM executions WHERE step = 1 AND attempt = 1",
  )!.kind, "cancelled");
  assert.ok(executionId);
  assert.ok(harness.post("create_workspace", { name: "derived" }).id, "the name is free again");
  assert.equal(harness.post("archive_workspace", { workspaceId: workspace }), null);
});
