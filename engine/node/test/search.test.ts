// Searching a workspace for its modules and targets.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, setup } from "./harness.ts";

function searchFor(harness: Harness, workspace: string, query: string): any[] {
  const reply = harness.http({
    method: "GET",
    path: "/api/search",
    query: { workspaceId: workspace, query },
    headers: {},
    body: "",
  });
  assert.equal(reply.status, 200, reply.body ?? "");
  return JSON.parse(reply.body!).matches;
}

const register = (harness: Harness, workspace: string, names: string[]) =>
  harness.post("register_manifests", {
    workspaceId: workspace,
    manifests: {
      test: Object.fromEntries(names.map((name) => [name, { parameters: [], waitFor: [], delayMs: 0 }])),
    },
  });

const found = (harness: Harness, workspace: string) =>
  Object.fromEntries(
    searchFor(harness, workspace, "test")
      .filter((match) => match.type !== "module")
      .map((match) => [match.name, match.run?.stepId ?? null]),
  );

test("a target's latest run is its most recent, and registering doesn't forget it", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 0]);
  const first = harness.submit(workspace).executionId as string;
  harness.child("a", 1, first, "child", []);
  const second = harness.submit(workspace).executionId as string;
  harness.child("a", 2, second, "child", []);
  harness.child("a", 3, second, "child", []);
  const run = second.split(":")[0];
  register(harness, workspace, ["ok", "other"]);
  assert.deepEqual(found(harness, workspace), {
    ok: `${run}:1`,
    child: `${run}:3`,
    other: null,
  });
});

test("archiving a module forgets its targets that never ran", () => {
  const { harness, workspace } = setup();
  register(harness, workspace, ["ok", "other"]);
  const { runId } = harness.submit(workspace);
  harness.post("archive_module", { workspaceId: workspace, moduleName: "test" });
  assert.deepEqual(found(harness, workspace), { ok: `${runId}:1` });

  const { id: fresh } = harness.post("create_workspace", { name: "fresh" });
  register(harness, fresh, ["ok"]);
  harness.post("archive_module", { workspaceId: fresh, moduleName: "test" });
  assert.deepEqual(searchFor(harness, fresh, "test"), []);
});

test("search finds registered workflows and targets that have run, best first", () => {
  const { harness, workspace } = setup();
  harness.post("register_manifests", {
    workspaceId: workspace,
    manifests: {
      "examples.catalog": {
        train_churn_model: { parameters: [], waitFor: [], delayMs: 0 },
        churn_report: { parameters: [], waitFor: [], delayMs: 0 },
      },
    },
  });

  const churn = searchFor(harness, workspace, "churn");
  assert.deepEqual(
    churn.map((m) => `${m.type}:${m.module}/${m.name}`).sort(),
    ["workflow:examples.catalog/churn_report", "workflow:examples.catalog/train_churn_model"],
  );
  assert.equal(churn[0].run, null, "registered but never run");
  // Matching more of a word ranks higher: all of "train" against part of "churn".
  assert.equal(searchFor(harness, workspace, "train")[0].name, "train_churn_model");
  // A whole word matches the module and both its workflows equally. Ties keep the
  // order they're found in: a module's targets, then the module.
  assert.deepEqual(
    searchFor(harness, workspace, "examples").map((m) => [m.type, m.score]),
    [["workflow", 1], ["workflow", 1], ["module", 1]],
  );
  assert.deepEqual(searchFor(harness, workspace, "   "), []);
  assert.deepEqual(searchFor(harness, workspace, "nothing"), []);
});

test("a search result carries its target's latest execution", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace);
  let match = searchFor(harness, workspace, "ok")[0];
  assert.deepEqual(match.run, { runId, stepId: `${runId}:1`, stepNumber: 1, attempt: 1 });

  harness.finish("a", executionId);
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${runId}:1` });
  match = searchFor(harness, workspace, "ok")[0];
  assert.equal(match.run.attempt, 2);
});
