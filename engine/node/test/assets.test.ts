// Assets: how they're kept, and what a reference to one carries.

import assert from "node:assert/strict";
import { test } from "node:test";
import { setup } from "./harness.ts";
import { CACHE, parent } from "./scenarios.ts";

test("an asset is one row however many files it has, and the same one twice", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const key = "a".repeat(64);
  const entries = { "a/one.txt": [key, 3, {}], "a/two.txt": [key, 4, { x: 1 }] };
  harness.call("a", 1, "put_asset", [root, "named", entries]);
  const [id, name, count, size] = harness.reply("a", 1)[2];
  assert.deepEqual([name, count, size], ["named", 2, 7]);
  harness.call("a", 2, "put_asset", [root, "named", entries]);
  assert.equal(harness.reply("a", 2)[2][0], id);
  harness.call("a", 3, "put_asset", [root, "other", entries]);
  assert.notEqual(harness.reply("a", 3)[2][0], id);
  const { count: rows } = harness.sql.get<{ count: number }>(
    "SELECT count(*) AS count FROM assets",
  )!;
  assert.equal(rows, 2);

  harness.call("a", 4, "get_asset", [id, root]);
  assert.deepEqual(harness.reply("a", 4)[2], entries);
  const execution = harness.execution(workspace, root);
  assert.equal(execution.assets[id].totalSize, 7);
  assert.equal(execution.dependencies[id].type, "asset");
  assert.equal(execution.dependencies[id].asset.name, "named");

  // A reference carries the asset with it, on the wire and in what's cached.
  const child = harness.child("a", 5, root, "child", [["raw", 1, [["asset", id]]]], {
    cache: CACHE,
  });
  const frame = harness.sent.find(
    (s) => s.frame[1]?.command === "execute" && s.frame[1].params[0] === child,
  )!;
  assert.deepEqual(frame.frame[1].params[3][0][2], [["asset", id, "named", 2, 7]]);
  harness.message("a", "put_result", [child, ["raw", 1, [["asset", id]]]]);
  harness.message("a", "notify_terminated", [[child]]);
  const { result } = harness.sql.get<{ result: string }>("SELECT result FROM cache_entries")!;
  const reference = JSON.parse(result).value.references[0];
  assert.equal(reference.asset.totalCount, 2);
});

test("an asset's paths can be named like anything", () => {
  const { harness, workspace } = setup();
  const key = "a".repeat(64);
  const entries = ["constructor", "__proto__", "toString"].map((path) => ({
    path,
    blobKey: key,
    size: 1,
  }));
  const { assetId, totalCount } = harness.post("create_asset", { workspaceId: workspace, entries });
  assert.equal(totalCount, 3);
  assert.deepEqual(Object.keys(harness.get(`asset/${assetId}`).entries).sort(), [
    "__proto__",
    "constructor",
    "toString",
  ]);
  const twice = harness.post("create_asset", {
    workspaceId: workspace,
    entries: [entries[0], entries[0]],
  });
  assert.deepEqual(twice.details, { entries: "duplicate_path" });
});
