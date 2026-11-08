// The catalog, as workspaces and their bases share it, and as executions see
// it through their snapshots.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, setup } from "./harness.ts";

let requests = 100;

function derive(harness: Harness, workspace: string): string {
  return harness.post("create_workspace", { name: "derived", baseId: workspace }).id;
}

// Publishes from outside any run.
function publish(harness: Harness, workspaceId: string, path: unknown, value: unknown) {
  const reply = harness.http({
    method: "POST",
    path: "/api/publish_catalog",
    query: {},
    headers: {},
    body: JSON.stringify({ workspaceId, path, argument: ["json", JSON.stringify(value)] }),
  });
  return { status: reply.status, ...JSON.parse(reply.body!) };
}

const published = (harness: Harness, workspaceId: string, path: string, value: unknown) =>
  publish(harness, workspaceId, path, value).version.number as number;

// What an execution reads: the latest it can see, or a version by number.
function reads(harness: Harness, conn: string, execution: string, path: string, number?: number) {
  const id = requests++;
  harness.call(conn, id, "catalog_get", [execution, path, number ?? null]);
  const reply = harness.reply(conn, id)[2];
  return reply === null ? null : reply.number;
}

// The number of the first version after one, as a poll from an execution.
function next(harness: Harness, conn: string, execution: string, path: string, number: number) {
  const id = requests++;
  harness.call(conn, id, "select", [[{ type: "catalog", path, number }], execution, 0, false]);
  return harness.reply(conn, id)[2]?.value[1] ?? null;
}

test("a path is slash-separated segments of letters, digits and -_., with none empty or dotted", () => {
  const { harness, workspace } = setup();
  for (const path of ["datasets/customers", "a", "a-b_c.d/e"]) {
    assert.equal(publish(harness, workspace, path, 1).status, 200, path);
  }
  for (const path of ["", "/a", "a/", "a//b", "a/../b", ".", "a@1", "a:b", "a b", null, 1]) {
    const reply = publish(harness, workspace, path, 1);
    assert.equal(reply.status, 400, JSON.stringify(path));
    assert.deepEqual(reply.details, { path: "invalid" });
  }
});

test("publishing what a workspace already sees at the head writes nothing, wherever it was published", () => {
  const { harness, workspace } = setup();
  const derived = derive(harness, workspace);
  assert.deepEqual(publish(harness, workspace, "m", "one").created, true);
  const again = publish(harness, derived, "m", "one");
  assert.deepEqual([again.created, again.version.number], [false, 1]);
  assert.equal(published(harness, derived, "m", "two"), 2);
  // The base doesn't see the derived workspace's head, so "one" is still its own.
  assert.equal(publish(harness, workspace, "m", "one").created, false);
  assert.equal(published(harness, derived, "m", "one"), 3);
});

test("an execution's snapshot applies across its workspace's bases, not just the nearest one", () => {
  const { harness, workspace } = setup();
  const derived = derive(harness, workspace);
  harness.worker("a", derived);
  published(harness, workspace, "m", "one");
  const reader = harness.submit(derived).executionId as string;
  assert.equal(published(harness, derived, "m", "two"), 2);

  harness.restart();
  assert.equal(reads(harness, "a", reader, "m"), 1);
  assert.equal(reads(harness, "a", reader, "m", 2), 2, "a number isn't held to the snapshot");
  assert.equal(reads(harness, "a", reader, "m", 3), null);
  const later = harness.submit(derived).executionId as string;
  assert.equal(reads(harness, "a", later, "m"), 2);
});

test("what comes after a number is the first version the workspace can see", () => {
  const { harness, workspace } = setup();
  const derived = derive(harness, workspace);
  harness.worker("a", workspace);
  harness.worker("b", derived);
  const base = harness.submit(workspace).executionId as string;
  const own = harness.submit(derived).executionId as string;
  published(harness, workspace, "m", "one");
  published(harness, derived, "m", "two");
  published(harness, workspace, "m", "three");

  assert.equal(next(harness, "a", base, "m", 0), 1);
  assert.equal(next(harness, "a", base, "m", 1), 3);
  assert.equal(next(harness, "b", own, "m", 1), 2);
  assert.equal(next(harness, "b", own, "m", 3), null);
});

test("the catalog lists each visible path's head under a prefix, taken literally", () => {
  const { harness, workspace } = setup();
  const derived = derive(harness, workspace);
  published(harness, workspace, "models/a", 1);
  published(harness, workspace, "models/a", 2);
  published(harness, derived, "models/b", 3);
  published(harness, workspace, "data/x", 1);
  const list = (workspaceId: string, prefix?: string) =>
    harness
      .post("get_catalog", { workspaceId, prefix })
      .entries.map((e: any) => `${e.path}@${e.number}`);

  assert.deepEqual(list(derived), ["data/x@1", "models/a@2", "models/b@1"]);
  assert.deepEqual(list(workspace), ["data/x@1", "models/a@2"]);
  assert.deepEqual(list(workspace, "models/"), ["models/a@2"]);
  assert.deepEqual(list(workspace, "models/%"), []);
  assert.deepEqual(list(workspace, "model_"), []);
});

test("a path's versions are listed newest first, a page at a time, as the workspace sees them", () => {
  const { harness, workspace } = setup();
  const derived = derive(harness, workspace);
  published(harness, workspace, "m", "one");
  published(harness, derived, "m", "two");
  published(harness, workspace, "m", "three");
  assert.equal(published(harness, workspace, "m", "one"), 4);
  const numbers = (workspaceId: string, limit: number, before?: number) =>
    harness
      .post("get_catalog_versions", { workspaceId, path: "m", limit, before })
      .versions.map((v: any) => v.number);

  assert.deepEqual(numbers(workspace, 2), [4, 3]);
  assert.deepEqual(numbers(workspace, 2, 3), [1]);
  assert.deepEqual(numbers(derived, 10), [4, 3, 2, 1]);
});

test("a re-run sees what the last attempt to be assigned saw, past one that never was", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  published(harness, workspace, "m", "one");
  const { stepId, executionId: first } = harness.submit(workspace);
  // Its successor waits for an hour, and is cancelled by the re-run, unassigned.
  harness.message("a", "suspend", [first, harness.now + 3_600_000]);
  harness.message("a", "notify_terminated", [[first]]);
  published(harness, workspace, "m", "two");

  harness.restart();
  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 3);
  assert.equal(harness.execution(workspace, `${stepId}:2`).completion.kind, "cancelled");
  const third = harness.executes("a").at(-1)!;
  assert.equal(third, `${stepId}:3`);
  assert.equal(reads(harness, "a", third, "m"), 1);
});

test("an attempt released by a catalog wait sees past the snapshot its run was submitted with", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  published(harness, workspace, "m", "one");
  const { stepId, executionId: first } = harness.post("submit_workflow", {
    workspaceId: workspace,
    module: "test",
    target: "ok",
    arguments: [],
    catalog: "m@1",
  });
  assert.equal(reads(harness, "a", first, "m"), 1);
  harness.message("a", "suspend", [first, null, { path: "m" }]);
  harness.message("a", "notify_terminated", [[first]]);

  harness.restart();
  published(harness, workspace, "m", "two");
  const second = harness.executes("a").at(-1)!;
  assert.equal(second, `${stepId}:2`);
  assert.equal(reads(harness, "a", second, "m"), 2);
});
