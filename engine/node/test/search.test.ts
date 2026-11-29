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
