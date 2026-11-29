// Cold storage: which settled runs are put there and when, what an archived run
// still answers and what brings one back, and the Node host's archive of what's
// put.

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdtempSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { forcedPass, startForced } from "../../core/src/cold.ts";
import { migrations } from "../../core/src/schema.ts";
import { migrate } from "../../core/src/sql/migrate.ts";
import { State } from "../../core/src/state.ts";
import { FsColdStore } from "../src/server.ts";
import { NodeSql } from "../src/sql.ts";
import { type Harness, handle, raw } from "./harness.ts";
import { CACHE, coldSetup, coldState, finishedRun, historyRows, streaming } from "./scenarios.ts";

function state(): State {
  const sql = new NodeSql(":memory:");
  migrate(sql, migrations);
  return new State(
    {
      sql,
      now: () => 1_000_000_000,
      random: (bytes) => randomBytes(bytes),
      connections: () => [],
      dispatch: () => {},
    },
    { version: "0.0", apiVersion: "0.0", requireAuth: false, superTokenHash: null },
  );
}

function addRun(s: State, external: string, argumentBytes: number): void {
  const { id } = s.sql.get<{ id: number }>(
    "INSERT INTO runs (external_id, created_at) VALUES (?, 0) RETURNING id",
    external,
  )!;
  // Spread across steps, as a big run is: many of them, none huge.
  for (let n = 1; argumentBytes > 0; n++, argumentBytes -= 100_000) {
    s.sql.run(
      `INSERT INTO steps (run_id, number, module, target, type, arguments, created_at)
       VALUES (?, ?, 'm', 't', 'task', ?, 0)`,
      id,
      n,
      "x".repeat(Math.min(argumentBytes, 100_000)),
    );
  }
}

const puts = (s: State) =>
  s.effects.flatMap((effect) => (effect.type === "coldPut" ? [effect.key] : []));

test("a run too big for one bundle stays hot, and isn't read again by later passes", () => {
  const s = state();
  addRun(s, "Small", 1000);
  addRun(s, "Huge", 20 * 1024 * 1024);
  addRun(s, "After", 1000);

  startForced(s);
  for (let i = 0; i < 5 && s.forcedAt !== null; i++) forcedPass(s);
  assert.deepEqual(puts(s).sort(), ["After", "Small"]);

  // Another pass reads nothing of it, so puts nothing and costs nothing.
  s.effects = [];
  s.putting.clear();
  let read = 0;
  const all = s.sql.all.bind(s.sql);
  s.sql.all = (<T>(query: string, ...params: Parameters<typeof all>[1][]) => {
    if (query.includes("FROM steps")) read++;
    return all<T>(query, ...params);
  }) as typeof s.sql.all;
  startForced(s);
  assert.deepEqual(puts(s).sort(), ["After", "Small"]);
  assert.equal(read, 2, "only the two that fit are read");
});

test("archived runs whose ids differ only by case are kept apart", async () => {
  const dir = mkdtempSync(join(tmpdir(), "coflux-cold-"));
  const store = new FsColdStore(dir);
  assert.equal(await store.put("abc", "lower"), true);
  assert.equal(await store.put("ABC", "upper"), true);
  assert.equal(await store.get("abc"), "lower");
  assert.equal(await store.get("ABC"), "upper");
  const names = readdirSync(dir);
  assert.equal(new Set(names.map((name) => name.toLowerCase())).size, 2);
  assert.equal(await store.get("missing"), null);
  assert.equal(await store.put("../escape", "x"), false);
});

test("a put of a key that's put again is superseded, and never lands after the newer one", async () => {
  const dir = mkdtempSync(join(tmpdir(), "coflux-cold-"));
  const store = new FsColdStore(dir);
  const results = await Promise.all([store.put("R", "old"), store.put("R", "new")]);
  // The older one is no longer the engine's to hear about: it would report a
  // put that the newer one has replaced.
  assert.deepEqual(results, [null, true]);
  assert.equal(await store.get("R"), "new");
});

// Runs each wake until there's nothing left, losing memory before each, as a
// host that unloads between timers would. What each wake put, by count.
function wakesUntilDone(harness: Harness): number[] {
  const batches: number[] = [];
  for (let wakes = 0; harness.wakeAt !== null; wakes++) {
    assert.ok(wakes < 100, "it finishes");
    harness.now = Math.max(harness.now, harness.wakeAt);
    harness.wakeAt = null;
    harness.restart();
    harness.engine.wake();
    batches.push(harness.puts.length);
    harness.settle();
  }
  return batches;
}

test("an archived run's topics are what they were, served from its bundle", () => {
  const { harness, workspace } = coldSetup();
  const { run, child, input, stream } = finishedRun(harness, workspace);
  const paths = [
    `workspaces/${workspace}/runs/${run}`,
    `workspaces/${workspace}/runs/${run}/steps`,
    `workspaces/${workspace}/runs/${run}/executions/${child}`,
    `streams/${stream}`,
    `inputs/${input}`,
    `workspaces/${workspace}/workflows/test/ok`,
  ];
  const before = paths.map((path) => harness.get(path));
  assert.ok(before.every((value) => value !== undefined));
  const asked = harness.post("get_input", { inputId: input });
  assert.ok(historyRows(harness, run) > 0);

  harness.rotate();
  assert.deepEqual(harness.puts.map((p) => p.key), [run]);
  assert.ok(coldState(harness, run).archiving, "noted while it's being put");
  harness.settle();
  assert.equal(historyRows(harness, run), 0);
  assert.equal(coldState(harness, run).archiving, null);
  assert.ok(coldState(harness, run).archived);

  // Without the bundle in memory, as after a restart: the host fetches it first.
  harness.restart();
  assert.deepEqual(paths.map((path) => harness.get(path)), before);
  assert.deepEqual(harness.post("get_input", { inputId: input }), asked);
  assert.equal(historyRows(harness, run), 0, "reading doesn't bring it back");

  // A subscription waits for the bundle.
  harness.restart();
  const subscribed = harness.subscribe("t", 1, paths[0]!);
  assert.equal(subscribed(), undefined);
  assert.deepEqual(harness.gets, [run]);
  harness.settle();
  assert.deepEqual(subscribed(), before[0]);
});

test("a re-run brings an archived run back, under the same id", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  const id = () =>
    harness.sql.get<{ id: number }>("SELECT id FROM runs WHERE external_id = ?", run)!.id;
  const before = id();
  const rows = historyRows(harness, run);
  harness.rotate();
  harness.settle();
  harness.restart();

  const stepId = child.split(":").slice(0, 2).join(":");
  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 2);
  assert.equal(id(), before);
  assert.equal(coldState(harness, run).archived, null);
  assert.equal(historyRows(harness, run), rows + 1, "everything, and the new attempt");
  assert.ok(harness.executes("a").includes(`${stepId}:2`));
  const topic = harness.get(`workspaces/${workspace}/runs/${run}/steps`);
  assert.deepEqual(Object.keys(topic.steps[stepId].attempts), ["1", "2"]);
});

test("a worker naming an archived run is held until it's fetched, and kept in order", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  const [other] = root.split(":");
  harness.call("a", 10, "select", [[{ type: "execution", id: child }], root, null, false, false]);
  harness.message("a", "put_result", [root, ["raw", 7, []]]);
  assert.equal(harness.reply("a", 10), undefined);
  assert.deepEqual(harness.gets, [run]);
  assert.equal(harness.run(workspace, other!).result, null, "what came after waits too");

  harness.settle();
  assert.deepEqual(harness.reply("a", 10)[2], {
    winner: 0,
    status: "ok",
    value: ["raw", 42, []],
  });
  assert.equal(harness.run(workspace, other!).result.value.data, 7);
  assert.ok(coldState(harness, run).archived, "read from the bundle, not brought back");
  assert.equal(historyRows(harness, run), 0);
  assert.deepEqual(harness.closes, []);

  // Cancelling would change it, so that brings it back.
  harness.call("a", 11, "cancel", [[{ type: "execution", id: child }], root]);
  assert.ok(harness.reply("a", 11));
  assert.equal(coldState(harness, run).archived, null);
});

test("a value's data is never taken for a reference to an archived run", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  const [other] = root.split(":");
  harness.message("a", "put_result", [root, ["raw", { id: child, input: `${run}/i1` }, []]]);
  harness.call("a", 5, "submit", [
    "test", "child", "task", [["raw", child, []]], root, null, [0], null, null, null, 0, null,
  ]);
  assert.deepEqual(harness.gets, [], "nothing fetched");
  assert.ok(harness.reply("a", 5), "nothing held");
  assert.deepEqual(harness.run(workspace, other!).result.value.data, { id: child, input: `${run}/i1` });
  assert.ok(coldState(harness, run).archived);
  assert.equal(historyRows(harness, run), 0);
});

test("waiting for an archived execution reads its outcome, and holds nothing back", () => {
  const { harness, workspace } = coldSetup();
  const { run, child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 5, "submit", [
    "test", "child", "task", [["raw", { type: "ref", index: 0 }, [["execution", child, "test", "child"]]]],
    root, null, [0], null, null, null, 0, null,
  ]);
  assert.equal(harness.reply("a", 5), undefined, "held for the bundle");
  assert.deepEqual(harness.gets, [run]);
  harness.settle();
  const waiting = harness.reply("a", 5)[2][0] as string;
  assert.ok(harness.executes("a").includes(waiting), "not gated: it's settled");
  const dependencies = harness.execution(workspace, waiting).dependencies;
  assert.deepEqual(dependencies[child], {
    type: "result",
    execution: { executionId: child, module: "test", target: "child" },
    pending: false,
  });
  assert.ok(coldState(harness, run).archived);
  assert.equal(historyRows(harness, run), 0);
});

test("waiting on an archived run's open input brings it back, and an answered one doesn't", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace, ["ok"]);
  const asker = harness.submit(workspace).executionId as string;
  const [run] = asker.split(":");
  harness.call("a", 1, "submit_input", [asker, "A?", {}, null, null, null, null, null, null]);
  const answered = harness.reply("a", 1)[2] as string;
  harness.call("a", 2, "submit_input", [asker, "B?", {}, null, null, null, null, null, null]);
  const open = harness.reply("a", 2)[2] as string;
  harness.post("respond_input", { inputId: answered, value: "yes" });
  harness.finish("a", asker);
  harness.rotate();
  harness.settle();
  harness.restart();

  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 3, "select", [[{ type: "input", id: answered }], root, null, false, false]);
  harness.settle();
  assert.deepEqual(harness.reply("a", 3)[2], { winner: 0, status: "ok", value: ["raw", "yes", []] });
  assert.ok(coldState(harness, run!).archived);

  harness.call("a", 4, "select", [[{ type: "input", id: open }], root, null, false, false]);
  assert.equal(harness.reply("a", 4), undefined);
  assert.equal(coldState(harness, run!).archived, null);
  harness.post("respond_input", { inputId: open, value: "no" });
  assert.deepEqual(harness.reply("a", 4)[2], { winner: 0, status: "ok", value: ["raw", "no", []] });
});

test("a worker's held messages lost with memory get its connection closed", () => {
  const { harness, workspace } = coldSetup();
  const { child } = finishedRun(harness, workspace);
  harness.rotate();
  harness.settle();
  harness.restart();
  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 10, "select", [[{ type: "execution", id: child }], root, null, false, false]);
  assert.equal(harness.reply("a", 10), undefined);

  harness.restart();
  assert.deepEqual(harness.closes, [{ conn: "a", reason: "messages_lost" }]);
  harness.settle();
  assert.equal(harness.reply("a", 10), undefined);
});

test("archiving survives losing memory between its two steps, and a lost put is made again", () => {
  const { harness, workspace } = coldSetup();
  const { run } = finishedRun(harness, workspace);
  harness.rotate();
  harness.restart();
  harness.settle();
  assert.ok(coldState(harness, run).archived);
  assert.equal(historyRows(harness, run), 0);

  const second = harness.submit(workspace).executionId as string;
  harness.finish("a", second);
  const [again] = second.split(":");
  harness.rotate();
  harness.puts = [];
  harness.restart();
  assert.ok(coldState(harness, again!).archiving, "left noted, and hot");
  assert.ok(historyRows(harness, again!) > 0);
  harness.rotate();
  assert.deepEqual(harness.puts.map((p) => p.key), [again]);
  harness.settle();
  assert.ok(coldState(harness, again!).archived);
});

test("a run that changes while it's being put stays hot, as does one whose put fails", () => {
  const { harness, workspace } = coldSetup();
  const { run } = finishedRun(harness, workspace);
  const rows = historyRows(harness, run);
  harness.rotate();
  // Settled again by the time the put is confirmed, but not as it was put.
  harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:1` });
  harness.finish("a", `${run}:1:2`);
  harness.settle();
  assert.deepEqual(coldState(harness, run), { archiving: null, archived: null });
  assert.equal(historyRows(harness, run), rows + 1);

  harness.rotate();
  const [put] = harness.puts.splice(0);
  assert.equal(put!.key, run);
  harness.engine.coldStored(put!.key, false);
  assert.deepEqual(coldState(harness, run), { archiving: null, archived: null });
  assert.ok(historyRows(harness, run) > 0);
});

test("a run something live still reads from isn't archived", () => {
  const { harness, workspace } = coldSetup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", 0, []]]);
  harness.message("a", "stream_append", [producer, 0, 1, ["raw", 1, []]]);
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.finish("a", producer);
  harness.message("a", "stream_subscribe", [7, consumer, stream, 0, null, 1]);

  harness.rotate();
  assert.deepEqual(harness.puts, [], "the producer's run has a reader, the consumer's is running");
  harness.finish("a", consumer);
  harness.rotate();
  assert.equal(harness.puts.length, 2);
});

test("a stream being read as it's written goes on being read across a forced pass", () => {
  const { harness, workspace } = coldSetup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_subscribe", [7, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", 0, []]]);
  harness.rotate();
  assert.deepEqual(harness.puts, [], "both are running");
  harness.message("a", "stream_append", [producer, 0, 1, ["raw", 1, []]]);
  harness.message("a", "stream_close", [producer, 0, null]);
  assert.deepEqual(harness.delivered(consumer, 7), {
    items: [
      [0, ["raw", 0, []]],
      [1, ["raw", 1, []]],
    ],
    closed: [["complete", null]],
  });
});

test("passing the size threshold archives old settled runs, across losing memory", () => {
  const { harness, workspace } = coldSetup({ archiveThreshold: 0 });
  harness.worker("a", workspace);
  const first = harness.submit(workspace).executionId as string;
  harness.finish("a", first);
  const [run] = first.split(":");
  harness.advance(60_000, { hibernating: true });
  assert.equal(harness.puts.length, 0, "too new");

  harness.now += 25 * 60 * 60 * 1000;
  harness.submit(workspace);
  assert.equal(harness.wakeAt, harness.now, "a pass is due");
  harness.advance(1, { hibernating: true });
  assert.deepEqual(harness.puts.map((p) => p.key), [run], "only the old settled one");
  harness.restart();
  harness.settle();
  assert.ok(coldState(harness, run!).archived);
  harness.advance(60_000, { hibernating: true });
  assert.equal(harness.wakeAt, null, "and then nothing more to do");
  assert.deepEqual(harness.puts, []);
});

test("under the size threshold, nothing is archived or timed", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  harness.finish("a", harness.submit(workspace).executionId as string);
  harness.now += 25 * 60 * 60 * 1000;
  harness.finish("a", harness.submit(workspace).executionId as string);
  assert.equal(harness.wakeAt, null);
  assert.deepEqual(harness.puts, []);
});

test("a forced pass is done in batches, by the timer, across losing memory", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  const runs: string[] = [];
  for (let i = 0; i < 120; i++) {
    const id = harness.submit(workspace).executionId as string;
    harness.finish("a", id);
    runs.push(id.split(":")[0]!);
  }
  harness.rotate();
  assert.equal(harness.puts.length, 50, "the first batch, before rotate_epoch returns");
  harness.settle();
  assert.equal(harness.wakeAt, harness.now, "and the rest straight after");
  // A wake after losing memory may find the last batch already done.
  assert.deepEqual(wakesUntilDone(harness).filter((n) => n > 0), [50, 20]);
  assert.ok(runs.every((run) => coldState(harness, run).archived));
});

test("a forced pass examines a bounded number of runs at a time, each once", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  // Unfinished, with nothing to run them.
  for (let i = 0; i < 450; i++) harness.submit(workspace, "nobody");
  const settledRuns: string[] = [];
  for (let i = 0; i < 10; i++) {
    const id = harness.submit(workspace).executionId as string;
    harness.finish("a", id);
    settledRuns.push(id.split(":")[0]!);
  }
  // Newer than the pass, so not in it.
  harness.rotate();
  assert.equal(harness.puts.length, 0, "200 unsettled runs examined, and nothing more");
  const later = harness.submit(workspace).executionId as string;
  harness.finish("a", later);
  const batches = wakesUntilDone(harness);
  assert.deepEqual(batches.slice(0, 2), [0, 10], "200, then 50 more and the 10 settled");
  assert.ok(batches.length <= 3, "the unsettled ones aren't gone over again");
  assert.ok(settledRuns.every((run) => coldState(harness, run).archived));
  assert.equal(coldState(harness, later.split(":")[0]!).archived, null);
  assert.equal(harness.wakeAt, null);
});

test("a run asked for again by its idempotency key is found though it's archived", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  const first = harness.submit(workspace, "ok", { idempotencyKey: "k" });
  harness.finish("a", first.executionId);
  harness.rotate();
  harness.settle();
  harness.restart();
  assert.ok(coldState(harness, first.runId).archived);

  const again = harness.submit(workspace, "ok", { idempotencyKey: "k" });
  assert.equal(again.runId, first.runId);
  assert.deepEqual(harness.executes("a"), [first.executionId], "nothing run again");
  assert.notEqual(harness.submit(workspace, "ok", { idempotencyKey: "other" }).runId, first.runId);
});

test("a cached result is taken though the run that produced it is archived, with nothing fetched", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace, ["ok", "child"]);
  const first = harness.submit(workspace).executionId as string;
  const original = harness.child("a", first, "child", [raw(42)], { cache: CACHE });
  harness.finish("a", original, 84);
  harness.finish("a", first);
  harness.rotate();
  harness.settle();
  harness.restart();
  const [run] = original.split(":");
  assert.ok(coldState(harness, run!).archived);

  const second = harness.submit(workspace).executionId as string;
  const hit = harness.child("a", second, "child", [raw(42)], { cache: CACHE });
  assert.ok(!harness.executes("a").includes(hit));
  assert.deepEqual(harness.gets, []);
  const id = harness.select("a", second, [handle(hit)]);
  assert.deepEqual(harness.answer("a", id), { value: { winner: 0, status: "ok", value: raw(84) } });
});

test("an asset made in an archived run is still read by a re-run of one of its steps", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace, ["ok", "producer", "consumer"]);
  const root = harness.submit(workspace).executionId as string;
  const producer = harness.child("a", root, "producer");
  const key = "b".repeat(64);
  const entries = { "data.txt": [key, 25, {}] };
  const [asset] = harness.reply("a", harness.call("a", "put_asset", [producer, "data", entries]))[2];
  harness.finish("a", producer);
  const consumer = harness.child("a", root, "consumer");
  harness.finish("a", consumer);
  harness.finish("a", root);
  const [run] = root.split(":");
  harness.rotate();
  harness.settle();
  harness.restart();
  assert.ok(coldState(harness, run!).archived);

  const stepId = consumer.split(":").slice(0, 2).join(":");
  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 2);
  const again = `${stepId}:2`;
  assert.ok(harness.executes("a").includes(again));
  assert.deepEqual(harness.answer("a", harness.call("a", "get_asset", [asset, again])), { value: entries });
});

test("a child run is re-run though it and the run that started it are archived", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace, ["ok", "child"]);
  const root = harness.submit(workspace).executionId as string;
  const step = harness.child("a", root, "child", [], { type: "workflow" });
  const child = harness.execution(workspace, step).result.execution.executionId as string;
  const [parentRun] = root.split(":");
  const [childRun] = child.split(":");
  harness.finish("a", child, 42);
  harness.finish("a", root);
  harness.rotate();
  harness.settle();
  harness.restart();
  assert.ok(coldState(harness, parentRun!).archived);
  assert.ok(coldState(harness, childRun!).archived);

  const stepId = child.split(":").slice(0, 2).join(":");
  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 2);
  assert.ok(harness.executes("a").includes(`${stepId}:2`));
  harness.finish("a", `${stepId}:2`, 99);
  assert.equal(harness.result(workspace, childRun!).value.data, 99);
  assert.equal(harness.topic(workspace, childRun!).parent.executionId, step);
  assert.ok(coldState(harness, parentRun!).archived, "the parent is only named, not brought back");
});

test("a stream of an archived run is read from its bundle, once it's fetched, to the end", () => {
  const { harness, workspace } = coldSetup();
  const { producer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_append", [producer, 0, 0, raw("a")]);
  harness.message("a", "stream_append", [producer, 0, 1, raw("b")]);
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.finish("a", producer);
  const [, consumer] = harness.executes("a");
  harness.finish("a", consumer!);
  const [run] = producer.split(":");
  harness.rotate();
  harness.settle();
  harness.restart();
  assert.ok(coldState(harness, run!).archived);

  const reader = harness.submit(workspace, "consumer").executionId as string;
  harness.message("a", "stream_subscribe", [1, reader, stream, 0, null, 16]);
  assert.deepEqual(harness.delivered(reader, 1), { items: [], closed: [] });
  assert.deepEqual(harness.gets, [run]);
  harness.settle();
  assert.deepEqual(harness.delivered(reader, 1), {
    items: [
      [0, raw("a")],
      [1, raw("b")],
    ],
    closed: [["complete", null]],
  });
});

test("a run suspended until later isn't archived, and a re-run carries its stream on", () => {
  const { harness, workspace } = coldSetup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.finish("a", consumer);
  const [run] = producer.split(":");
  harness.message("a", "stream_append", [producer, 0, 0, raw("a")]);
  harness.suspend("a", producer, { executeAfter: harness.now + 3_600_000 });
  harness.rotate();
  assert.deepEqual(harness.puts.map((p) => p.key), [consumer.split(":")[0]], "only the settled one");
  harness.settle();

  const stepId = `${run}:1`;
  const { attempt } = harness.post("rerun_step", { workspaceId: workspace, stepId });
  const resumed = `${stepId}:${attempt}`;
  assert.equal(harness.executes("a").at(-1), resumed);
  assert.deepEqual(harness.registerStream("a", resumed, 0), { id: stream, index: 0, head: 0 });
  harness.message("a", "stream_append", [resumed, 0, 1, raw("b")]);
  harness.message("a", "stream_close", [resumed, 0, null]);
  harness.finish("a", resumed);

  const reader = harness.submit(workspace, "consumer").executionId as string;
  harness.message("a", "stream_subscribe", [1, reader, stream, 0, null, 16]);
  assert.deepEqual(harness.delivered(reader, 1).items.map(([sequence]) => sequence), [0, 1]);
  assert.deepEqual(harness.delivered(reader, 1).closed, [["complete", null]]);
});
