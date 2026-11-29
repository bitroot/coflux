// Concurrency permits, as they're rebuilt from the active executions after
// losing memory.

import assert from "node:assert/strict";
import { test } from "node:test";
import { sha256 } from "@coflux/core";
import { attemptOf, handle, type Harness, raw, setup } from "./harness.ts";
import { CACHE, gates } from "./scenarios.ts";

const TARGETS = ["ok", "child", "leaf", "alpha", "beta"];

function parent(harness: Harness, workspace: string): string {
  harness.worker("a", workspace, TARGETS, { concurrency: 0 });
  return harness.submit(workspace).executionId as string;
}

// The key a target's limit is shown under in the queue, for a namespace and no
// arguments.
const shownKey = (namespace: string) => sha256(JSON.stringify([namespace, null])).slice(0, 10);

const RETRY = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };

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

const LIMIT_ONE = { limit: 1 };

test("a concurrency permit held across losing memory still holds, until completion", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const first = harness.child("a", 1, root, "child", [["raw", 1, []]], { concurrency: LIMIT_ONE });
  const second = harness.child("a", 2, root, "child", [["raw", 2, []]], { concurrency: LIMIT_ONE });
  assert.ok(harness.executes("a").includes(first));
  assert.ok(!harness.executes("a").includes(second));

  // Who holds the permit is rebuilt from the active executions, before anything
  // has happened to look at the queue again.
  harness.restart();
  assert.deepEqual(gates(harness, workspace, "concurrency"), {
    [second]: [{ type: "concurrency", key: shownKey("test:child"), limit: 1, holders: [first] }],
  });

  harness.restart();
  harness.message("a", "record_heartbeats", [{ [first]: 1, [root]: 1 }]);
  assert.ok(!harness.executes("a").includes(second), "still held after a restart");
  harness.restart();
  harness.finish("a", first);
  assert.ok(harness.executes("a").includes(second));
  assert.deepEqual(gates(harness, workspace, "concurrency"), {});
});

test("a group's limit holds its children, in the order they came, and survives losing memory", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  harness.message("a", "register_group", [root, 0, "batch", 1]);
  const retries = { limit: 1, backoff_min_ms: 0, backoff_max_ms: 0 };
  harness.call("a", 1, "submit", [
    "test", "child", "task", [["raw", 1, []]], root, 0, null, null, null, null, 0, retries,
  ]);
  const first = harness.reply("a", 1)[2][0] as string;
  const second = harness.child("a", 2, root, "child", [["raw", 2, []]], { group: 0 });
  // Not in the group, so neither counted nor held.
  const outside = harness.child("a", 3, root, "child", [["raw", 3, []]]);
  assert.ok(harness.executes("a").includes(first));
  assert.ok(harness.executes("a").includes(outside));
  assert.ok(!harness.executes("a").includes(second));

  harness.restart();
  assert.deepEqual(gates(harness, workspace, "group"), {
    [second]: [{ type: "group", key: `${root}/0`, parent: root, group: 0, limit: 1, holders: [first] }],
  });

  // A crash is retried, and the retry comes after what was already waiting,
  // though it's in line first.
  harness.now += 1;
  harness.message("a", "record_heartbeats", [{ [first]: 1, [root]: 1, [outside]: 1 }]);
  harness.message("a", "notify_terminated", [[first]]);
  const [run, step] = first.split(":");
  const retry = `${run}:${step}:2`;
  assert.ok(harness.executes("a").includes(second));
  assert.ok(!harness.executes("a").includes(retry));
  harness.restart();
  harness.finish("a", second);
  harness.advance(0);
  assert.ok(harness.executes("a").includes(retry));
});

test("a limit keyed on arguments holds back only a repeat of the ones it names", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const byFirst = { limit: 1, params: [0] };
  const one = harness.child("a", root, "child", [raw(1), raw("a")], { concurrency: byFirst });
  const two = harness.child("a", root, "child", [raw(2), raw("a")], { concurrency: byFirst });
  const again = harness.child("a", root, "child", [raw(1), raw("b")], { concurrency: byFirst });
  assert.deepEqual(harness.executes("a").slice(1), [one, two]);

  const byAll = { limit: 1, params: true };
  const a = harness.child("a", root, "leaf", [raw(1), raw("a")], { concurrency: byAll });
  const b = harness.child("a", root, "leaf", [raw(1), raw("b")], { concurrency: byAll });
  const repeat = harness.child("a", root, "leaf", [raw(1), raw("a")], { concurrency: byAll });
  assert.deepEqual(harness.executes("a").slice(3), [a, b]);
  assert.deepEqual(Object.keys(gates(harness, workspace, "concurrency")).sort(), [again, repeat].sort());

  const mark = harness.mark();
  harness.finish("a", two);
  harness.finish("a", b);
  assert.deepEqual(harness.since(mark, "a"), [], "neither was holding what they wait for");
  harness.finish("a", one);
  harness.finish("a", a);
  assert.deepEqual(harness.executes("a").slice(5), [again, repeat]);
  assert.deepEqual(harness.executed("a", again)!.arguments, [raw(1), raw("b")]);
});

test("targets naming one namespace share a limit, and without one each target has its own", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const shared = { limit: 1, namespace: "shared" };
  const alpha = harness.child("a", root, "alpha", [], { concurrency: shared });
  const beta = harness.child("a", root, "beta", [], { concurrency: shared });
  assert.deepEqual(harness.executes("a").slice(1), [alpha]);
  assert.deepEqual(gates(harness, workspace, "concurrency"), {
    [beta]: [{ type: "concurrency", key: shownKey("shared"), limit: 1, holders: [alpha] }],
  });
  harness.finish("a", alpha);
  assert.deepEqual(harness.executes("a").slice(2), [beta]);

  const own = harness.child("a", root, "alpha", [], { concurrency: { limit: 1 } });
  const other = harness.child("a", root, "beta", [], { concurrency: { limit: 1 } });
  // And with no limit at all, as many as the worker takes.
  const free = [1, 2, 3].map((n) => harness.child("a", root, "child", [raw(n)]));
  assert.deepEqual(harness.executes("a").slice(3), [own, other, ...free]);
});

// A holder and one waiting behind it, under one of two kinds of limit. Each
// call is under a limit of its own.
type Contend = (harness: Harness, root: string, n: number) => { holder: string; waiter: string };

const underKey: Contend = (harness, root, n) => {
  const concurrency = { limit: 1, namespace: `n${n}` };
  const holder = harness.child("a", root, "child", [raw(n)], { concurrency, retries: RETRY });
  harness.now += 1;
  const waiter = harness.child("a", root, "child", [raw(-n)], { concurrency });
  return { holder, waiter };
};

const inGroup: Contend = (harness, root, n) => {
  harness.message("a", "register_group", [root, n, null, 1]);
  const holder = harness.child("a", root, "child", [raw(n)], { group: n, retries: RETRY });
  harness.now += 1;
  const waiter = harness.child("a", root, "child", [raw(-n)], { group: n });
  return { holder, waiter };
};

function releases(contend: Contend, type: string) {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const queue = harness.subscribe("t", 1, `workspaces/${workspace}/queue`);
  const waiting = () => Object.keys(gates(harness, workspace, type));

  // Cancelled.
  let { holder, waiter } = contend(harness, root, 1);
  assert.ok(harness.executes("a").includes(holder));
  assert.deepEqual(waiting(), [waiter]);
  assert.equal(harness.cancel(workspace, holder).status, 200);
  assert.ok(harness.aborts("a").includes(holder));
  assert.ok(harness.executes("a").includes(waiter));
  assert.deepEqual(waiting(), []);

  // Failed: what was waiting goes before the retry, which then waits its turn.
  ({ holder, waiter } = contend(harness, root, 2));
  harness.now += 1;
  harness.fail("a", holder, { type: "RuntimeError", message: "boom" });
  harness.advance(0);
  const retry = attemptOf(holder, 2);
  assert.ok(harness.executes("a").includes(waiter));
  assert.ok(!harness.executes("a").includes(retry));
  assert.deepEqual(waiting(), [retry]);
  assert.deepEqual(queue(), harness.get(`workspaces/${workspace}/queue`));
  harness.finish("a", waiter);
  assert.ok(harness.executes("a").includes(retry));

  // Suspended: likewise for the attempt that resumes it.
  ({ holder, waiter } = contend(harness, root, 3));
  harness.now += 1;
  const resumed = harness.suspend("a", holder);
  assert.ok(harness.executes("a").includes(waiter));
  assert.ok(!harness.executes("a").includes(resumed));
  assert.deepEqual(waiting(), [resumed]);
  assert.deepEqual(gates(harness, workspace, type)[resumed][0].holders, [waiter]);
  assert.deepEqual(queue(), harness.get(`workspaces/${workspace}/queue`));
  harness.finish("a", waiter);
  assert.ok(harness.executes("a").includes(resumed));
  assert.deepEqual(waiting(), []);
}

test("a target's permit is given up however its holder ends, and its next attempt waits its turn", () => {
  releases(underKey, "concurrency");
});

test("a group's place is given up however its holder ends, and its next attempt waits its turn", () => {
  releases(inGroup, "group");
});

test("a limit is counted in each workspace on its own, for runs submitted from outside as well", () => {
  const { harness, workspace: base } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: base });
  harness.worker("a", base, ["ok"], { concurrency: 0 });
  harness.worker("b", derived, ["ok"], { concurrency: 0 });
  const limited = { concurrency: { limit: 1 } };

  const baseFirst = harness.submit(base, "ok", limited).executionId as string;
  const baseSecond = harness.submit(base, "ok", limited).executionId as string;
  assert.deepEqual(harness.executes("a"), [baseFirst]);
  assert.deepEqual(Object.keys(gates(harness, base, "concurrency")), [baseSecond]);

  const derivedFirst = harness.submit(derived, "ok", limited).executionId as string;
  const derivedSecond = harness.submit(derived, "ok", limited).executionId as string;
  assert.deepEqual(harness.executes("b"), [derivedFirst], "the base's holder isn't counted here");
  assert.deepEqual(gates(harness, derived, "concurrency")[derivedSecond][0].holders, [derivedFirst]);

  harness.finish("a", baseFirst);
  assert.deepEqual(harness.executes("a"), [baseFirst, baseSecond], "nor this one's there");
  assert.deepEqual(harness.executes("b"), [derivedFirst]);
});

test("a cache hit takes no permit, and a memo hit takes no place in a group", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const limited = { concurrency: { limit: 1 } };
  harness.finish("a", harness.child("a", root, "child", [raw(1)], { ...limited, cache: CACHE }), "cached");
  const holder = harness.child("a", root, "child", [raw(2)], limited);
  assert.ok(harness.executes("a").includes(holder));

  const mark = harness.mark();
  const hit = harness.child("a", root, "child", [raw(1)], { ...limited, cache: CACHE });
  assert.equal(harness.execution(workspace, hit).completion.kind, "cached");
  assert.deepEqual(harness.answer("a", harness.select("a", root, [handle(hit)])), {
    value: { winner: 0, status: "ok", value: raw("cached") },
  });
  assert.deepEqual(gates(harness, workspace, "concurrency"), {});
  assert.deepEqual(harness.since(mark, "a").filter((frame) => frame[0] === 1), [], "nothing sent to run");

  // Started outside the group, and still running when the group links it.
  const original = harness.child("a", root, "leaf", [raw(1)], { memo: true });
  harness.message("a", "register_group", [root, 0, null, 1]);
  assert.equal(harness.child("a", root, "leaf", [raw(1)], { memo: true, group: 0 }), original);
  const spawned = harness.child("a", root, "leaf", [raw(2)], { group: 0 });
  assert.ok(harness.executes("a").includes(spawned));
  assert.deepEqual(gates(harness, workspace, "group"), {});
});

test("a step waiting on its target's permit takes no place in its group, and a place coming free doesn't let it in", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  harness.message("a", "register_group", [root, 0, null, 2]);
  const limited = { group: 0, concurrency: { limit: 1 } };
  const first = harness.child("a", root, "child", [raw(1)], limited);
  const second = harness.child("a", root, "child", [raw(2)], limited);
  const other = harness.child("a", root, "leaf", [], { group: 0 });
  assert.deepEqual(harness.executes("a").slice(1), [first, other]);
  // The queue shows every limit it has no room under, and it holds no place of
  // its own in the group.
  assert.deepEqual(Object.keys(gates(harness, workspace, "concurrency")), [second]);
  assert.deepEqual(gates(harness, workspace, "group")[second][0].holders, [first, other]);

  const mark = harness.mark();
  harness.finish("a", other);
  assert.deepEqual(harness.since(mark, "a"), []);
  assert.deepEqual(gates(harness, workspace, "group"), {});
  assert.deepEqual(gates(harness, workspace, "concurrency")[second][0].holders, [first]);
  harness.finish("a", first);
  assert.deepEqual(harness.executes("a").slice(3), [second]);
});

test("a group's limit is its parent's alone: another parent's group, a member's own children and the parent finishing don't change it", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  const another = harness.submit(workspace).executionId as string;
  for (const p of [root, another]) harness.message("a", "register_group", [p, 0, null, 2]);
  const members = [1, 2, 3].map((n) => harness.child("a", root, "child", [raw(n)], { group: 0 }));
  const theirs = harness.child("a", another, "child", [raw(1)], { group: 0 });
  assert.deepEqual(harness.executes("a").slice(2), [...members.slice(0, 2), theirs]);
  assert.deepEqual(Object.keys(gates(harness, workspace, "group")), [members[2]]);

  const leaf = harness.child("a", members[0]!, "leaf");
  assert.ok(harness.executes("a").includes(leaf));
  assert.deepEqual(gates(harness, workspace, "group")[members[2]!][0].holders, members.slice(0, 2));

  harness.finish("a", root, "done");
  assert.equal(harness.execution(workspace, root).result.type, "value");
  assert.ok(!harness.executes("a").includes(members[2]!));
  assert.equal(gates(harness, workspace, "group")[members[2]!][0].parent, root);
  harness.finish("a", members[0]!);
  assert.ok(harness.executes("a").includes(members[2]!));
});

test("a workflow submitted into a group is held at the first step of the run it spawns", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace);
  harness.message("a", "register_group", [root, 0, null, 1]);
  const steps = [1, 2].map((n) =>
    harness.child("a", root, "child", [raw(n)], { type: "workflow", group: 0 }),
  );
  const [first, second] = steps.map(
    (step) => harness.execution(workspace, step).result.execution.executionId as string,
  );
  assert.deepEqual(harness.executes("a").slice(1), [first]);
  assert.deepEqual(gates(harness, workspace, "group"), {
    [second!]: [{ type: "group", key: `${root}/0`, parent: root, group: 0, limit: 1, holders: [first] }],
  });

  const waiting = steps.map((step) => harness.select("a", root, [handle(step)]));
  harness.finish("a", first!, "first");
  assert.deepEqual(harness.executes("a").slice(2), [second]);
  harness.finish("a", second!, "second");
  assert.deepEqual(
    waiting.map((id) => harness.answer("a", id)),
    ["first", "second"].map((v) => ({ value: { winner: 0, status: "ok", value: raw(v) } })),
  );
});
