// The catalog, as workspaces and their bases share it, and as executions see
// it through their snapshots.

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  type Harness,
  attemptOf,
  catalogHandle,
  handle,
  json,
  raw,
  setup,
} from "./harness.ts";
import { attempts, coldSetup, coldState } from "./scenarios.ts";

let requests = 100;

function derive(harness: Harness, workspace: string): string {
  return harness.post("create_workspace", { name: "derived", baseId: workspace }).id;
}

// Publishes from outside any run: a JSON value, or an argument as the API takes
// one.
function publish(harness: Harness, workspaceId: string, path: unknown, value: unknown) {
  return publishArgument(harness, workspaceId, path, json(value));
}

function publishArgument(harness: Harness, workspaceId: string, path: unknown, argument: unknown) {
  const { status, body } = harness.request("publish_catalog", { workspaceId, path, argument });
  return { status, ...body };
}

// An asset of one three-byte file, put by an execution.
function asset(harness: Harness, conn: string, execution: string, name: string): string {
  const entries = { [`${name}.txt`]: ["a".repeat(64), 3, {}] };
  const id = harness.call(conn, "put_asset", [execution, name, entries]);
  return harness.reply(conn, id)[2][0];
}

// A value that is an asset, as a worker sends it, and as it's handed back.
const assetValue = (id: string) => ["raw", { type: "ref", index: 0 }, [["asset", id]]];
const assetRead = (id: string, name: string) => [
  "raw",
  { type: "ref", index: 0 },
  [["asset", id, name, 1, 3]],
];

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

  // The base can't see the derived workspace's version, by number or otherwise.
  harness.worker("b", workspace);
  const base = harness.submit(workspace).executionId as string;
  assert.equal(reads(harness, "b", base, "m"), 1);
  assert.deepEqual(harness.catalogGet("b", base, "m", 2), { error: "invisible" });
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
  assert.equal(reads(harness, "a", base, "m"), null, "what a poll finds is past the snapshot");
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

  // The catalog topic shows the same heads, with their values, and a newer
  // version in the base overtakes the derived workspace's own.
  const topic = (workspaceId: string) =>
    Object.values(harness.get(`workspaces/${workspaceId}/catalog`)).map(
      (v: any) => `${v.path}@${v.number}=${v.value.data}`,
    );
  assert.deepEqual(topic(derived), ["data/x@1=1", "models/a@2=2", "models/b@1=3"]);
  assert.deepEqual(topic(workspace), ["data/x@1=1", "models/a@2=2"]);
  published(harness, workspace, "models/b", 4);
  assert.deepEqual(list(derived), ["data/x@1", "models/a@2", "models/b@2"]);
  assert.deepEqual(topic(derived), ["data/x@1=1", "models/a@2=2", "models/b@2=4"]);
  assert.deepEqual(topic(workspace), ["data/x@1=1", "models/a@2=2", "models/b@2=4"]);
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

function publishes(harness: Harness, id: number, execution: string, path: string, value: unknown) {
  harness.call("a", id, "catalog_publish", [execution, path, ["raw", value, []]]);
  return harness.reply("a", id)[2] as number;
}

test("a select parked on a catalog path is answered by a publish, after losing memory", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const watcher = harness.submit(workspace).executionId as string;
  const writer = harness.submit(workspace).executionId as string;
  harness.call("a", 1, "select", [[{ type: "catalog", path: "models/m" }], watcher, null, false]);
  assert.equal(harness.reply("a", 1), undefined);

  harness.restart();
  assert.equal(publishes(harness, 2, writer, "models/m", "v1"), 1);
  assert.deepEqual(harness.reply("a", 1)[2], { winner: 0, status: "ok", value: ["raw", 1, []] });

  const handle = { type: "catalog", path: "models/m", number: 1 };
  harness.call("a", 3, "select", [[handle], watcher, null, false]);
  harness.restart();
  assert.equal(publishes(harness, 4, writer, "models/m", "v1"), 1, "the same value is no version");
  assert.equal(harness.reply("a", 3), undefined);
  harness.restart();
  assert.equal(publishes(harness, 5, writer, "models/m", "v2"), 2);
  assert.deepEqual(harness.reply("a", 3)[2].value, ["raw", 2, []]);

  // What each answer handed back is recorded as read.
  const dependencies = harness.execution(workspace, watcher).dependencies;
  assert.deepEqual(Object.keys(dependencies).sort(), ["models/m@1", "models/m@2"]);
  assert.equal(dependencies["models/m@2"].version.publishedBy, writer);
});

test("a successor held by a catalog wait is released by a publish, after losing memory", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const watcher = harness.submit(workspace).executionId as string;
  const [run] = watcher.split(":");
  harness.message("a", "suspend", [watcher, null, { path: "models/m" }]);
  harness.message("a", "notify_terminated", [[watcher]]);
  const writer = harness.submit(workspace).executionId as string;
  assert.equal(harness.executes("a").at(-1), writer);
  const waiting = () => harness.execution(workspace, `${run}:1:2`).dependencies["models/m@0+"];
  assert.equal(waiting().pending, true);

  harness.restart();
  publishes(harness, 1, writer, "models/m", "v1");
  assert.equal(waiting().pending, false);
  // Released with a fresh snapshot, so it sees what released it.
  const second = harness.executes("a").at(-1)!;
  assert.equal(second, `${run}:1:2`);
  assert.equal(reads(harness, "a", second, "models/m"), 1);

  // A wait from here is for what follows @1.
  harness.message("a", "suspend", [second, null, { path: "models/m" }]);
  harness.message("a", "notify_terminated", [[second]]);
  const third = `${run}:1:3`;
  assert.deepEqual(harness.get(`workspaces/${workspace}/queue`)[third].dependencies, [
    { type: "catalog", path: "models/m", number: 1 },
  ]);
  harness.restart();
  assert.ok(!harness.executes("a").includes(third));
  assert.equal(publishes(harness, 2, writer, "models/m", "v1"), 1);
  assert.ok(!harness.executes("a").includes(third), "the same value again is no version");
  publishes(harness, 3, writer, "models/m", "v2");
  assert.equal(harness.executes("a").at(-1), third);
  assert.equal(reads(harness, "a", third, "models/m"), 2);
});

test("an execution reads the catalog as it was when it was assigned, and its run's writes", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const writer = harness.submit(workspace).executionId as string;
  publishes(harness, 1, writer, "models/m", "v1");
  const reader = harness.submit(workspace).executionId as string;
  publishes(harness, 2, writer, "models/m", "v2");

  harness.restart();
  assert.equal(reads(harness, "a", reader, "models/m"), 1);
  assert.equal(reads(harness, "a", writer, "models/m"), 2);
  publishes(harness, 5, reader, "models/m", "v3");
  assert.equal(reads(harness, "a", reader, "models/m"), 3);
});

test("an execution reads back the value it published, and a path that isn't one is refused, to read or to publish", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  assert.deepEqual(harness.catalogPublish("a", root, "models/m", raw({ v: 1 })), { value: 1 });
  assert.deepEqual(harness.catalogGet("a", root, "models/m"), {
    value: { number: 1, value: raw({ v: 1 }) },
  });
  const after = harness.select("a", root, [catalogHandle("models/m", 0)], { timeoutMs: 0 });
  assert.deepEqual(harness.answer("a", after), { value: { winner: 0, status: "ok", value: raw(1) } });

  assert.deepEqual(harness.catalogGet("a", root, "models/../m"), { error: "invalid_path" });
  assert.deepEqual(harness.catalogPublish("a", root, "a b", raw(1)), { error: "invalid_path" });
  assert.deepEqual(harness.closes, []);
});

test("a read hands back the version's value, and the run topic shows who published it and who read it", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const root = harness.submit(workspace).executionId as string;
  const producer = harness.child("a", root, "child");
  const model = asset(harness, "a", producer, "model");
  assert.deepEqual(harness.catalogPublish("a", producer, "models/churn", assetValue(model)), {
    value: 1,
  });
  harness.finish("a", producer);

  // The root was assigned before the publish, but it's the same run.
  const found = { value: { number: 1, value: assetRead(model, "model") } };
  assert.deepEqual(harness.catalogGet("a", root, "models/churn"), found);
  const consumer = harness.child("a", root, "child");
  assert.deepEqual(harness.catalogGet("a", consumer, "models/churn", 1), found);

  const published = harness.execution(workspace, producer).published;
  assert.deepEqual(Object.keys(published), ["models/churn@1"]);
  const version = published["models/churn@1"];
  assert.deepEqual(
    [version.path, version.number, version.publishedBy, version.value.data],
    ["models/churn", 1, producer, { type: "ref", index: 0 }],
  );
  assert.equal(version.value.references[0].assetId, model);
  for (const reader of [root, consumer]) {
    assert.deepEqual(harness.execution(workspace, reader).dependencies, {
      "models/churn@1": { type: "catalog", path: "models/churn", number: 1, version, pending: false },
    });
  }
  assert.deepEqual(harness.execution(workspace, root).published, {});
});

test("a value published from outside a run is kept as the API encodes it, with no publisher, and one naming an unknown asset is refused", () => {
  const { harness, workspace } = setup();
  const config = publish(harness, workspace, "configs/training", { threshold: 0.7 });
  assert.equal(config.created, true);
  assert.deepEqual(config.version.value, {
    type: "raw",
    data: { type: "dict", items: ["threshold", 0.7] },
    references: [],
  });
  assert.equal(config.version.publishedBy, null);
  const none = publish(harness, workspace, "configs/none", null);
  assert.deepEqual([none.created, none.version.value.data], [true, null]);

  const { assetId } = harness.post("create_asset", {
    workspaceId: workspace,
    entries: [{ path: "report.txt", blobKey: "a".repeat(64), size: 5 }],
  });
  const report = publishArgument(harness, workspace, "reports/daily", ["asset", assetId]);
  assert.deepEqual([report.created, report.version.number], [true, 1]);
  assert.deepEqual(report.version.value.data, { type: "ref", index: 0 });
  assert.equal(report.version.value.references[0].assetId, assetId);
  const again = publishArgument(harness, workspace, "reports/daily", ["asset", assetId]);
  assert.equal(again.created, false);
  const listed = harness.post("get_catalog", { workspaceId: workspace, prefix: "reports/" });
  assert.equal(listed.entries[0].value.references[0].asset.totalCount, 1);

  const unknown = publishArgument(harness, workspace, "reports/daily", ["asset", "Anope"]);
  assert.deepEqual(unknown, {
    status: 404,
    error: "not_found",
    details: { argument: "asset_unknown" },
  });
  const { versions } = harness.post("get_catalog_versions", {
    workspaceId: workspace,
    path: "reports/daily",
  });
  assert.equal(versions.length, 1);
});

test("publishing the asset a path already holds writes nothing, and another asset is a new version", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const rows = asset(harness, "a", root, "rows");
  assert.deepEqual(harness.catalogPublish("a", root, "data/rows", assetValue(rows)), { value: 1 });
  assert.deepEqual(harness.catalogPublish("a", root, "data/rows", assetValue(rows)), { value: 1 });
  const more = asset(harness, "a", root, "more");
  assert.deepEqual(harness.catalogPublish("a", root, "data/rows", assetValue(more)), { value: 2 });
  assert.deepEqual(Object.keys(harness.execution(workspace, root).published), [
    "data/rows@1",
    "data/rows@2",
  ]);
});

test("a worker is refused a value naming an unknown asset, a wait on a path that isn't one, and a cancel naming a path, and nothing changes", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const root = harness.submit(workspace).executionId as string;
  const child = harness.child("a", root, "child");

  const unknown = ["raw", { type: "ref", index: 0 }, [["asset", "Anope"]]];
  assert.deepEqual(harness.catalogPublish("a", root, "data/x", unknown), { error: "asset_not_found" });
  assert.deepEqual(harness.post("get_catalog", { workspaceId: workspace }).entries, []);
  const wait = harness.select("a", root, [handle(child), catalogHandle("a b")]);
  assert.deepEqual(harness.answer("a", wait), { error: "invalid_path" });

  // Only executions and inputs can be cancelled, and the cancel is refused whole.
  const cancel = harness.call("a", "cancel", [[handle(child), catalogHandle("models/m")], root]);
  assert.deepEqual(harness.answer("a", cancel), { error: "invalid_handle" });
  assert.deepEqual(harness.aborts("a"), []);
  harness.finish("a", child, "done");
  const after = harness.select("a", root, [handle(child)], { timeoutMs: 0 });
  assert.deepEqual(harness.answer("a", after), {
    value: { winner: 0, status: "ok", value: raw("done") },
  });
  assert.deepEqual(harness.catalogGet("a", root, "models/m"), { value: null });
  assert.deepEqual(harness.closes, []);
});

test("a suspension waiting on a path that isn't one fails the execution, which is told to stop, and nothing resumes it", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const { runId, executionId } = harness.submit(workspace);
  harness.message("a", "suspend", [executionId, null, { path: "bad path" }]);
  harness.message("a", "notify_terminated", [[executionId]]);

  assert.deepEqual(harness.result(workspace, runId).error, {
    type: "InvalidCatalogPath",
    message: 'invalid catalog path: "bad path"',
    frames: [],
  });
  assert.deepEqual(harness.aborts("a"), [executionId]);
  assert.equal(attempts(harness, executionId), 1);
  assert.deepEqual(harness.get(`workspaces/${workspace}/queue`), {});
});

test("a run submitted as of a version sees the whole catalog as it was then, in every step", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  published(harness, workspace, "models/m", "v1");
  published(harness, workspace, "configs/c", "c1");
  published(harness, workspace, "models/m", "v2");

  const reader = harness.submit(workspace, "ok", { catalog: "models/m@1" }).executionId as string;
  assert.equal(reads(harness, "a", reader, "models/m"), 1);
  assert.equal(reads(harness, "a", reader, "configs/c"), null, "published after models/m@1");
  const child = harness.child("a", reader, "child");
  assert.equal(reads(harness, "a", child, "models/m"), 1);
  assert.equal(reads(harness, "a", child, "configs/c"), null);

  const later = harness.submit(workspace).executionId as string;
  assert.equal(reads(harness, "a", later, "models/m"), 2);
  assert.equal(reads(harness, "a", later, "configs/c"), 1);
});

test("a version to run as of has to be one the workspace can see, named as path@n", () => {
  const { harness, workspace } = setup();
  const derived = derive(harness, workspace);
  harness.worker("a", workspace);
  const { stepId, executionId } = harness.submit(workspace);
  harness.finish("a", executionId);
  published(harness, derived, "models/m", "v1");
  const cases: [string, string][] = [
    ["models/m@2", "not_found"],
    ["other@1", "not_found"],
    ["models/m@1", "invisible"],
    ["models/m", "invalid"],
    ["models/m@0", "invalid"],
    ["models/m@x", "invalid"],
    ["@1", "invalid"],
    ["a b@1", "invalid"],
  ];
  for (const [catalog, error] of cases) {
    const submitted = harness.request("submit_workflow", {
      workspaceId: workspace,
      module: "test",
      target: "ok",
      arguments: [],
      catalog,
    });
    assert.deepEqual([submitted.status, submitted.body.details], [400, { catalog: error }], catalog);
    const rerun = harness.request("rerun_step", { workspaceId: workspace, stepId, catalog });
    assert.deepEqual([rerun.status, rerun.body.details], [400, { catalog: error }], catalog);
  }
  assert.equal(attempts(harness, executionId), 1);
  assert.ok(harness.submit(derived, "ok", { catalog: "models/m@1" }).runId, "the derived one sees it");
});

test("a re-run can be given the latest catalog or one as of a version, and a plain re-run keeps that choice", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  published(harness, workspace, "m", "one");
  const { stepId, executionId: first } = harness.submit(workspace);
  assert.equal(reads(harness, "a", first, "m"), 1);
  harness.finish("a", first);
  published(harness, workspace, "m", "two");

  const rerun = (catalog?: string) => {
    const { attempt } = harness.post("rerun_step", { workspaceId: workspace, stepId, catalog });
    const id = `${stepId}:${attempt}`;
    const number = reads(harness, "a", id, "m");
    harness.finish("a", id);
    return number;
  };
  assert.equal(rerun(), 1);
  assert.equal(rerun("latest"), 2);
  harness.restart();
  assert.equal(rerun(), 2);
  assert.equal(rerun("m@1"), 1);
  assert.equal(rerun(), 1);
});

test("an attempt resuming a plain suspension sees what the suspended one saw, though more has been published", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  published(harness, workspace, "m", "one");
  const first = harness.submit(workspace).executionId as string;
  assert.equal(reads(harness, "a", first, "m"), 1);
  published(harness, workspace, "m", "two");

  const second = harness.suspend("a", first);
  harness.restart();
  assert.equal(harness.executes("a").at(-1), second);
  assert.equal(reads(harness, "a", second, "m"), 1);
});

test("each iteration of a recurrent step reads the catalog as it is when it starts", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  published(harness, workspace, "m", "one");
  const root = harness.submit(workspace).executionId as string;
  const first = harness.child("a", root, "child", [], { recurrent: true });
  assert.equal(reads(harness, "a", first, "m"), 1);
  published(harness, workspace, "m", "two");
  harness.finish("a", first, null);

  const second = attemptOf(first, 2);
  assert.equal(harness.executes("a").at(-1), second);
  assert.equal(reads(harness, "a", second, "m"), 2);
});

test("a wait without a number is for what follows whatever the execution can see, its own run's publishes included", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok"], { concurrency: 0 });
  const poll = (execution: string) => {
    const id = harness.select("a", execution, [catalogHandle("models/m")], { timeoutMs: 0 });
    return (harness.answer("a", id) as { value: any }).value;
  };
  const writer = harness.submit(workspace).executionId as string;
  assert.deepEqual(harness.catalogPublish("a", writer, "models/m", raw("v1")), { value: 1 });
  assert.equal(poll(writer), null, "its own publish is in its view");
  const reader = harness.submit(workspace).executionId as string;
  assert.equal(poll(reader), null, "assigned after @1, so it's in the snapshot");

  assert.deepEqual(harness.catalogPublish("a", writer, "models/m", raw("v2")), { value: 2 });
  assert.equal(poll(writer), null);
  assert.deepEqual(poll(reader), { winner: 0, status: "ok", value: raw(2) });
});

test("a select that suspends on several paths is released by a version at any of them, and drops its other waits", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok"], { concurrency: 0 });
  const { stepId, executionId: watcher } = harness.submit(workspace);
  const handles = [catalogHandle("data/a", 0), catalogHandle("data/b", 0)];
  const id = harness.select("a", watcher, handles, { timeoutMs: 0, suspend: true });
  assert.deepEqual(harness.answer("a", id), { value: null });
  assert.deepEqual(harness.aborts("a"), [watcher]);
  harness.message("a", "notify_terminated", [[watcher]]);
  const successor = `${stepId}:2`;
  const waits = () => harness.execution(workspace, successor).dependencies;
  assert.deepEqual(waits(), {
    "data/a@0+": { type: "catalog", path: "data/a", number: 0, version: null, pending: true },
    "data/b@0+": { type: "catalog", path: "data/b", number: 0, version: null, pending: true },
  });

  harness.restart();
  assert.ok(!harness.executes("a").includes(successor));
  published(harness, workspace, "data/b", "b");
  assert.equal(harness.executes("a").at(-1), successor);
  assert.deepEqual(
    Object.values(waits()).map((w: any) => w.pending),
    [false, false],
  );
  assert.equal(reads(harness, "a", successor, "data/a"), null);
  assert.equal(reads(harness, "a", successor, "data/b"), 1);
});

test("a wait in a derived workspace is met by a publish in its base, and one in the base isn't met by a publish in the derived workspace", () => {
  const { harness, workspace } = setup();
  const derived = derive(harness, workspace);
  harness.worker("a", workspace, ["ok"], { concurrency: 0 });
  harness.worker("b", derived, ["ok"], { concurrency: 0 });
  const { stepId, executionId: gated } = harness.submit(derived);
  harness.select("b", gated, [catalogHandle("models/m", 0)], { timeoutMs: 0, suspend: true });
  harness.message("b", "notify_terminated", [[gated]]);
  const parker = harness.submit(derived).executionId as string;
  const parked = harness.select("b", parker, [catalogHandle("models/m", 0)]);

  harness.restart();
  published(harness, workspace, "models/m", "base");
  assert.equal(harness.executes("b").at(-1), `${stepId}:2`);
  assert.deepEqual(harness.answer("b", parked), {
    value: { winner: 0, status: "ok", value: raw(1) },
  });

  const above = harness.submit(workspace).executionId as string;
  const unmet = harness.select("a", above, [catalogHandle("models/m", 1)]);
  published(harness, derived, "models/m", "own");
  assert.equal(harness.answer("a", unmet), undefined);
  published(harness, workspace, "models/m", "next");
  assert.deepEqual(harness.answer("a", unmet), { value: { winner: 0, status: "ok", value: raw(3) } });
});

test("the catalog, and a call parked on it, are untouched by a forced archive of the runs that published and read it", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace, ["ok"], { concurrency: 0 });
  const { runId: run, executionId: writer } = harness.submit(workspace);
  const first = asset(harness, "a", writer, "first");
  assert.deepEqual(harness.catalogPublish("a", writer, "models/m", assetValue(first)), { value: 1 });
  harness.finish("a", writer);
  const watcher = harness.submit(workspace).executionId as string;
  const parked = harness.select("a", watcher, [catalogHandle("models/m")]);

  harness.rotate();
  harness.settle();
  harness.restart();
  assert.ok(coldState(harness, run).archived);
  const numbers = () =>
    harness
      .post("get_catalog_versions", { workspaceId: workspace, path: "models/m" })
      .versions.map((v: any) => v.number);
  assert.deepEqual(numbers(), [1]);

  const reader = harness.submit(workspace).executionId as string;
  assert.deepEqual(harness.catalogGet("a", reader, "models/m"), {
    value: { number: 1, value: assetRead(first, "first") },
  });
  const second = asset(harness, "a", reader, "second");
  assert.deepEqual(harness.catalogPublish("a", reader, "models/m", assetValue(second)), { value: 2 });
  assert.deepEqual(numbers(), [2, 1]);
  assert.deepEqual(harness.answer("a", parked), { value: { winner: 0, status: "ok", value: raw(2) } });
});
