// Concurrency permits, as they're rebuilt from the active executions after
// losing memory.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, setup } from "./harness.ts";

function parent(harness: Harness, workspace: string): string {
  harness.worker("a", workspace, ["ok", "child", "leaf"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child", "leaf"] } }, 0]);
  return harness.submit(workspace).executionId as string;
}

// What the queue shows holding back each execution, by type.
function gates(harness: Harness, workspace: string, type: string) {
  const queue = harness.get(`workspaces/${workspace}/queue`);
  return Object.fromEntries(
    Object.entries(queue as Record<string, any>)
      .map(([id, entry]) => [id, entry.dependencies.filter((d: any) => d.type === type)])
      .filter(([, found]) => found.length > 0),
  );
}

test("each holder of a shared key holds a permit, across losing memory", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const limit = { limit: 2 };
  const ids = [1, 2, 3].map((n) =>
    harness.child("a", n, root, "child", [["raw", n, []]], { concurrency: limit }),
  );
  assert.deepEqual(harness.executes("a").slice(1), ids.slice(0, 2));

  harness.restart();
  const gated = gates(harness, workspace, "concurrency");
  assert.deepEqual(Object.keys(gated), [ids[2]]);
  assert.deepEqual(gated[ids[2]!][0].holders.sort(), ids.slice(0, 2).sort());

  harness.finish("a", ids[0]!);
  harness.restart();
  assert.ok(harness.executes("a").includes(ids[2]!));
  assert.deepEqual(gates(harness, workspace, "concurrency"), {});
});

test("a step under both its target's limit and its group's holds a permit under each, across losing memory", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  harness.message("a", "register_group", [root, 0, "batch", 1]);
  const both = harness.child("a", 1, root, "child", [["raw", 1, []]], {
    group: 0,
    concurrency: { limit: 1 },
  });
  // Limited by the same target's key, outside the group.
  const keyed = harness.child("a", 2, root, "child", [["raw", 2, []]], {
    concurrency: { limit: 1 },
  });
  // In the group, with no key of its own.
  const grouped = harness.child("a", 3, root, "leaf", [["raw", 3, []]], { group: 0 });
  assert.deepEqual(harness.executes("a").slice(1), [both]);

  harness.restart();
  const byKey = gates(harness, workspace, "concurrency");
  const byGroup = gates(harness, workspace, "group");
  assert.deepEqual(Object.keys(byKey), [keyed]);
  assert.deepEqual(byKey[keyed][0].holders, [both]);
  assert.deepEqual(Object.keys(byGroup), [grouped]);
  assert.deepEqual(byGroup[grouped][0].holders, [both]);

  harness.restart();
  harness.finish("a", both);
  assert.deepEqual(harness.executes("a").slice(2).sort(), [keyed, grouped].sort());
});
