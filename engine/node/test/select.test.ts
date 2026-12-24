// Waiting on executions from another: a call parked until it can be answered,
// and a suspension gated until it can resume.

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  type Harness,
  catalogHandle,
  handle,
  inputHandle,
  json,
  raw,
  setup,
  streamHandle,
} from "./harness.ts";
import { attempts, parent } from "./scenarios.ts";

// A parent with two children it can wait on, neither finished.
function children(harness: Harness, workspace: string) {
  const root = parent(harness, workspace);
  return { root, first: harness.child("a", root, "child"), second: harness.child("a", root, "child") };
}

test("a call parked on a result survives losing memory, with its socket", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, null, true, false]);
  assert.equal(harness.reply("a", 2), undefined);

  harness.restart();

  harness.message("a", "put_result", [child, ["raw", 7, []]]);
  assert.equal(harness.reply("a", 2)[2].value[1], 7);
});

test("a parked call's timeout survives losing memory", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, 5_000, false, false]);

  harness.restart();
  harness.advance(5_000);
  assert.equal(harness.reply("a", 2)[2], null);
});

test("a parked call is dropped with its connection, for the worker to send again", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, null, true, false]);
  harness.disconnect("a");
  const { count } = harness.sql.get<{ count: number }>(
    "SELECT count(*) AS count FROM parked_calls",
  )!;
  assert.equal(count, 0);
});

test("waiting with suspense frees the slot, and resumes on the result", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  const [run, step] = parent.split(":");
  harness.call("a", 2, "select", [[handle(child)], parent, 0, true, false]);
  const successor = `${run}:${step}:2`;
  assert.ok(!harness.executes("a").includes(successor), "held until the child has an answer");
  assert.ok(harness.sent.some((s) => s.frame[1]?.command === "abort"));

  harness.message("a", "notify_terminated", [[parent]]);
  harness.message("a", "put_result", [child, ["raw", 7, []]]);
  assert.ok(harness.executes("a").includes(successor));
});

test("a gate survives losing memory", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  const [run, step] = parent.split(":");
  harness.call("a", 2, "select", [[handle(child)], parent, 0, true, false]);

  harness.restart();

  const successor = `${run}:${step}:2`;
  assert.ok(!harness.executes("a").includes(successor));
  harness.message("a", "put_result", [child, ["raw", 7, []]]);
  harness.message("a", "notify_terminated", [[child]]);
  assert.ok(harness.executes("a").includes(successor));
});

test("a call parked by an execution goes when it ends, and its suspense can't start another attempt", () => {
  const { harness, workspace } = setup();
  const { parent, child } = harness.family(workspace);
  harness.call("a", 2, "select", [[handle(child)], parent, 5_000, true, false]);
  harness.message("a", "notify_terminated", [[parent]]);
  const { count } = harness.sql.get<{ count: number }>(
    "SELECT count(*) AS count FROM parked_calls",
  )!;
  assert.equal(count, 0);
  harness.advance(5_000, { hibernating: true });
  assert.equal(attempts(harness, parent), 1);
});

test("a select over several handles is answered by the first to resolve, naming it by its place", () => {
  const { harness, workspace } = setup();
  const { root, first, second } = children(harness, workspace);
  const question = harness.input("a", root);
  const id = harness.select("a", root, [inputHandle(question), handle(first), handle(second)]);
  assert.equal(harness.answer("a", id), undefined);

  harness.restart();
  harness.finish("a", second, "second");
  assert.deepEqual(harness.answer("a", id), {
    value: { winner: 2, status: "ok", value: raw("second") },
  });
  const before = harness.mark();
  harness.finish("a", first, "first");
  harness.post("respond_input", { inputId: question, value: "Alice" });
  assert.deepEqual(
    harness.since(before, "a").filter((frame) => frame[0] === 2 && frame[1] === id),
    [],
    "answered once",
  );

  // Of those already resolved, the first in order wins at once.
  const again = harness.select("a", root, [inputHandle(question), handle(first), handle(second)]);
  assert.deepEqual(harness.answer("a", again), {
    value: { winner: 0, status: "ok", value: raw("Alice") },
  });
});

test("an input, a stream reaching a sequence, a catalog version or the timeout can each win a select over several", () => {
  {
    const { harness, workspace } = setup();
    const { root, first } = children(harness, workspace);
    const question = harness.input("a", root);
    const id = harness.select("a", root, [handle(first), inputHandle(question)]);
    harness.post("respond_input", { inputId: question, value: { name: "Alice" } });
    assert.deepEqual(harness.answer("a", id), {
      value: { winner: 1, status: "ok", value: raw({ name: "Alice" }) },
    });
  }
  {
    const { harness, workspace } = setup();
    const { root, first } = children(harness, workspace);
    const stream = harness.registerStream("a", first, 0).id;
    const id = harness.select("a", root, [handle(first), streamHandle(stream, 1)]);
    harness.message("a", "stream_append", [first, 0, 0, raw("x")]);
    assert.equal(harness.answer("a", id), undefined, "not yet at the sequence");
    harness.message("a", "stream_append", [first, 0, 1, raw("y")]);
    assert.deepEqual(harness.answer("a", id), { value: { winner: 1, status: "ok" } });
  }
  {
    const { harness, workspace } = setup();
    const { root, first } = children(harness, workspace);
    const id = harness.select("a", root, [handle(first), catalogHandle("models/m")]);
    harness.post("publish_catalog", { workspaceId: workspace, path: "models/m", argument: json(1) });
    assert.deepEqual(harness.answer("a", id), { value: { winner: 1, status: "ok", value: raw(1) } });
  }
  {
    const { harness, workspace } = setup();
    const { root, first, second } = children(harness, workspace);
    const id = harness.select("a", root, [handle(first), handle(second)], { timeoutMs: 5_000 });
    harness.advance(4_999);
    assert.equal(harness.answer("a", id), undefined);
    harness.advance(1, { hibernating: true });
    assert.deepEqual(harness.answer("a", id), { value: null });
    const before = harness.mark();
    harness.finish("a", first);
    assert.deepEqual(harness.since(before, "a").filter((frame) => frame[1] === id), []);
  }
});

test("a select that suspends on several handles resumes once any one resolves, and the successor finds it the winner", () => {
  const { harness, workspace } = setup();
  const { root, first } = children(harness, workspace);
  const [run, step] = root.split(":");
  const question = harness.input("a", root);
  const handles = [inputHandle(question), handle(first)];
  const id = harness.select("a", root, handles, { timeoutMs: 0, suspend: true });
  assert.deepEqual(harness.answer("a", id), { value: null });
  assert.deepEqual(harness.aborts("a"), [root]);
  harness.message("a", "notify_terminated", [[root]]);

  harness.restart();
  const successor = `${run}:${step}:2`;
  const gates = () => harness.get(`workspaces/${workspace}/queue`)[successor].dependencies;
  assert.ok(!harness.executes("a").includes(successor));
  assert.deepEqual(gates(), [
    { type: "input", inputId: question },
    { type: "execution", executionId: first },
  ]);
  harness.finish("a", first, "child done");
  // The input is still unanswered, but the child finishing is enough.
  assert.equal(harness.executes("a").at(-1), successor);
  assert.deepEqual(gates(), []);
  const poll = harness.select("a", successor, handles, { timeoutMs: 0 });
  assert.deepEqual(harness.answer("a", poll), {
    value: { winner: 1, status: "ok", value: raw("child done") },
  });
  harness.finish("a", successor, "resumed");
  assert.equal(harness.result(workspace, run!).value.data, "resumed");
});

test("a select that cancels the rest cancels the executions with its answer, whether that comes later or at once, and leaves inputs", () => {
  const { harness, workspace } = setup();
  const { root, first, second } = children(harness, workspace);
  const question = harness.input("a", root);
  const handles = [handle(first), handle(second), inputHandle(question)];
  const result = (id: string) => harness.execution(workspace, id).result?.type ?? null;

  const waiting = harness.call("a", "select", [handles, root, null, false, true]);
  // What it asked for is kept, if the engine loses its memory meanwhile.
  harness.restart();
  harness.finish("a", first, 1);
  assert.deepEqual(harness.answer("a", waiting), { value: { winner: 0, status: "ok", value: raw(1) } });
  assert.deepEqual(harness.aborts("a"), [second]);
  assert.equal(result(second), "cancelled");
  assert.equal(result(first), "value");
  const input = harness.select("a", root, [inputHandle(question)], { timeoutMs: 0 });
  assert.deepEqual(harness.answer("a", input), { value: null });

  const third = harness.child("a", root, "child", [raw(3)]);
  harness.call("a", "select", [[handle(first), handle(third)], root, null, false, true]);
  assert.equal(result(third), "cancelled");

  // Nothing's cancelled unless it's asked for.
  const fourth = harness.child("a", root, "child", [raw(4)]);
  harness.select("a", root, [handle(first), handle(fourth)]);
  assert.equal(result(fourth), null);
});
