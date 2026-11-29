// Which pools launch for an execution's module, and what their workers are
// told to host.

import assert from "node:assert/strict";
import { test } from "node:test";
import { Harness } from "./harness.ts";

// The arguments a pool with these modules launches its worker with, for work
// in a module, or null if it doesn't launch for it.
function launchFor(modules: string[], module: string): string[] | null {
  const harness = new Harness(false, { launcherTypes: ["process"] });
  const { id: workspaceId } = harness.post("create_workspace", { name: "default" });
  const created = harness.post("create_pool", {
    workspaceId,
    poolName: "p",
    pool: { modules, launcher: { type: "process", directory: "/tmp" } },
  });
  assert.equal(created, null);
  harness.post("submit_workflow", { workspaceId, module, target: "t", arguments: [] });
  const launches = harness.launcherCalls.filter((c) => c.type === "launch");
  return launches.length > 0 ? (launches[0] as any).args : null;
}

test("a pool's module covers itself and its submodules, by whole components", () => {
  assert.deepEqual(launchFor(["myapp"], "myapp"), ["myapp"]);
  assert.deepEqual(launchFor(["myapp"], "myapp.workflows"), ["myapp"]);
  assert.deepEqual(launchFor(["myapp"], "myapp.jobs.nightly"), ["myapp"]);
  assert.equal(launchFor(["myapp"], "myapp2"), null);
  assert.equal(launchFor(["myapp.work"], "myapp.workflows"), null);
  assert.equal(launchFor(["myapp.workflows"], "myapp"), null);
});

test("any of a pool's modules will do, and its workers are started with all of them", () => {
  assert.deepEqual(launchFor(["other", "myapp.tasks"], "myapp.tasks.io"), ["other", "myapp.tasks"]);
  assert.equal(launchFor(["other", "myapp.tasks"], "myapp.workflows"), null);
});

test("a pool with no modules hosts everything, and tells its workers so", () => {
  assert.deepEqual(launchFor([], "anything.at.all"), ["--all-modules"]);
});
