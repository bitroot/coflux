// Values given from outside a run: assets assembled from blobs a client has
// already stored, as Studio does for an upload, and the JSON values and assets
// that a run is submitted with or the catalog is given.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, json, setup } from "./harness.ts";

const A = "a".repeat(64);
const B = "b".repeat(64);

const createAsset = (harness: Harness, workspaceId: string, entries: unknown, name?: unknown) =>
  harness.request("create_asset", { workspaceId, entries, ...(name === undefined ? {} : { name }) });

test("an asset is assembled from blobs by key, keeps each file's path, and is the same asset given the same files", () => {
  const { harness, workspace } = setup();
  const entries = [
    { path: "images/a.png", blobKey: A, size: 3 },
    { path: "images/nested/b.png", blobKey: B, size: 13, metadata: { width: 2 } },
  ];
  const created = createAsset(harness, workspace, entries, "images");
  assert.equal(created.status, 200);
  const { assetId } = created.body;
  assert.deepEqual(created.body, { assetId, name: "images", totalCount: 2, totalSize: 16 });
  assert.deepEqual(harness.get(`asset/${assetId}`), {
    name: "images",
    entries: {
      "images/a.png": { blobKey: A, size: 3, metadata: {} },
      "images/nested/b.png": { blobKey: B, size: 13, metadata: { width: 2 } },
    },
  });

  // In any order: an upload repeated after a failure costs nothing.
  assert.equal(createAsset(harness, workspace, [...entries].reverse(), "images").body.assetId, assetId);
  assert.notEqual(createAsset(harness, workspace, entries).body.assetId, assetId, "a name makes it another");
  assert.equal(harness.sql.get<{ n: number }>("SELECT count(*) AS n FROM assets")!.n, 2);
});

test("an asset's paths have to stay inside the directory it's restored to", () => {
  const { harness, workspace } = setup();
  for (const path of ["../escape.txt", "/absolute.txt", "a/../../b.txt", "a//b.txt", "./a.txt", "a/", "", "a\\b", "a\0b", 1]) {
    assert.deepEqual(
      createAsset(harness, workspace, [{ path: "fine.txt", blobKey: A, size: 1 }, { path, blobKey: A, size: 1 }]),
      { status: 400, body: { error: "bad_request", details: { entries: { "1": "invalid" } } } },
      JSON.stringify(path),
    );
  }
  assert.equal(createAsset(harness, workspace, [{ path: "a/.b/c..d", blobKey: A, size: 1 }]).status, 200);
});

test("an asset is a list of entries, each with a blob key, a size that isn't negative, and a path of its own", () => {
  const { harness, workspace } = setup();
  const refused = (entries: unknown, name?: unknown) => {
    const { status, body } = createAsset(harness, workspace, entries, name);
    assert.equal(status, 400, JSON.stringify(entries));
    return body.details;
  };
  assert.deepEqual(refused([]), { entries: "invalid" });
  assert.deepEqual(refused({ path: "a", blobKey: A, size: 1 }), { entries: "invalid" });
  for (const entry of [
    { path: "a.txt", blobKey: "nothex", size: 1 },
    { path: "a.txt", blobKey: A.toUpperCase(), size: 1 },
    { path: "a.txt", blobKey: A, size: -1 },
    { path: "a.txt", blobKey: A, size: 1.5 },
    { path: "a.txt", blobKey: A },
    { path: "a.txt", blobKey: A, size: 1, metadata: [] },
    null,
  ]) {
    assert.deepEqual(refused([entry]), { entries: { "0": "invalid" } }, JSON.stringify(entry));
  }
  const entry = { path: "a.txt", blobKey: A, size: 1 };
  assert.deepEqual(refused([entry, entry]), { entries: "duplicate_path" });
  assert.deepEqual(refused([entry], 7), { name: "invalid" });
  assert.deepEqual(createAsset(harness, "nowhere", [entry]), { status: 404, body: { error: "not_found" } });
  assert.equal(harness.sql.get<{ n: number }>("SELECT count(*) AS n FROM assets")!.n, 0);
});

test("an uploaded asset can be a run's argument, which its worker is handed as a reference with the asset's summary", () => {
  const { harness, workspace } = setup();
  const { assetId } = createAsset(harness, workspace, [{ path: "input.csv", blobKey: A, size: 8 }], "input").body;
  harness.worker("a", workspace, ["main"]);
  const { runId, executionId } = harness.submit(workspace, "main", { arguments: [["asset", assetId]] });
  assert.deepEqual(harness.executed("a", executionId)!.arguments, [
    ["raw", { type: "ref", index: 0 }, [["asset", assetId, "input", 1, 8]]],
  ]);
  assert.deepEqual(harness.topic(workspace, runId).steps[`${runId}:1`].arguments, [
    {
      type: "raw",
      data: { type: "ref", index: 0 },
      references: [
        {
          type: "asset",
          assetId,
          asset: {
            name: "input",
            totalCount: 1,
            totalSize: 8,
            entry: { path: "input.csv", blobKey: A, size: 8, metadata: {} },
          },
        },
      ],
    },
  ]);
});

test("a run is refused an argument that's neither JSON nor an asset there is, and nothing's started", () => {
  const { harness, workspace } = setup();
  const submit = (args: unknown[]) => {
    const { status, body } = harness.request("submit_workflow", {
      workspaceId: workspace,
      module: "test",
      target: "main",
      arguments: args,
    });
    return [status, body.details];
  };
  assert.deepEqual(submit([["asset", "Axxxxxxx"]]), [404, { arguments: "asset_unknown" }]);
  assert.deepEqual(submit([json(1), ["nonsense", "x"], "json", ["asset", 1]]), [
    400,
    { arguments: { "1": "invalid", "2": "invalid", "3": "invalid" } },
  ]);
  assert.deepEqual(submit([["json", "{"]]), [400, { arguments: { "0": "not_json" } }]);
  assert.deepEqual(harness.get(`workspaces/${workspace}/runs`), {});
});

test("the catalog can be given an uploaded asset or any JSON value from outside a run, null included", () => {
  const { harness, workspace } = setup();
  const publish = (path: string, argument: unknown) =>
    harness.request("publish_catalog", { workspaceId: workspace, path, argument });
  const versions = (path: string) =>
    harness.post("get_catalog_versions", { workspaceId: workspace, path }).versions;
  const { assetId } = createAsset(harness, workspace, [{ path: "c.parquet", blobKey: A, size: 11 }], "customers").body;

  assert.equal(publish("datasets/customers", ["asset", assetId]).status, 200);
  const [version] = versions("datasets/customers");
  assert.equal(version.number, 1);
  assert.deepEqual(version.value.references.map((r: any) => [r.type, r.assetId, r.asset.name]), [
    ["asset", assetId, "customers"],
  ]);
  assert.equal(publish("datasets/customers", ["asset", assetId]).body.created, false, "the same asset again is the same version");

  // A null value is one, rather than one that wasn't given.
  assert.equal(publish("configs/nothing", json(null)).status, 200);
  assert.deepEqual(versions("configs/nothing").map((v: any) => [v.number, v.value]), [
    [1, { type: "raw", data: null, references: [] }],
  ]);

  // With the same checks a run's arguments get.
  for (const argument of [["json", "not json"], ["nonsense", "x"], "json", [], null]) {
    assert.equal(publish("configs/bad", argument).status, 400, JSON.stringify(argument));
  }
  assert.deepEqual(publish("configs/bad", ["asset", "Axxxxxxx"]), {
    status: 404,
    body: { error: "not_found", details: { argument: "asset_unknown" } },
  });
  assert.deepEqual(versions("configs/bad"), []);
});
