// Producing into streams: which stream a registration is given, and what a
// producer's appends and closes are allowed to change.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, setup } from "./harness.ts";

let requests = 100;

// Registers the execution's stream at a position, giving the reply.
function register(harness: Harness, execution: string, position: number, ...config: unknown[]) {
  const id = requests++;
  harness.call("a", id, "stream_register", [execution, position, ...config]);
  return harness.reply("a", id)[2] as { id: string; index: number; head: number };
}

// Suspends an execution, giving the attempt that resumes it.
function suspend(harness: Harness, execution: string): string {
  harness.message("a", "suspend", [execution, null]);
  harness.message("a", "notify_terminated", [[execution]]);
  const [run, step, attempt] = execution.split(":");
  const next = `${run}:${step}:${Number(attempt) + 1}`;
  assert.equal(harness.executes("a").at(-1), next);
  return next;
}

function producer(harness: Harness, workspace: string): string {
  harness.worker("a", workspace, ["producer"]);
  return harness.submit(workspace, "producer").executionId as string;
}

test("a step's streams are numbered by the step, one per position, and registering again gives the same one", () => {
  const { harness, workspace } = setup();
  const first = producer(harness, workspace);
  const s0 = register(harness, first, 0);
  const s1 = register(harness, first, 1);
  assert.deepEqual([s0.index, s0.head, s1.index, s1.head], [0, -1, 1, -1]);
  assert.notEqual(s0.id, s1.id);
  assert.deepEqual(register(harness, first, 0), s0);
});

test("a resumed attempt carries on the paused stream at each position, but not one that was closed", () => {
  const { harness, workspace } = setup();
  const first = producer(harness, workspace);
  const s0 = register(harness, first, 0);
  const s1 = register(harness, first, 1);
  const s2 = register(harness, first, 2);
  harness.message("a", "stream_append", [first, s2.index, 0, ["raw", "x", []]]);
  harness.message("a", "stream_close", [first, s1.index, null]);
  const second = suspend(harness, first);

  assert.deepEqual(register(harness, second, 0), s0);
  const fresh = register(harness, second, 1);
  assert.deepEqual([fresh.index, fresh.head], [3, -1]);
  assert.deepEqual(register(harness, second, 2), { ...s2, head: 0 });
});

test("a stream stays paused through an attempt that suspends before reaching its position", () => {
  const { harness, workspace } = setup();
  const first = producer(harness, workspace);
  const s0 = register(harness, first, 0);
  const s1 = register(harness, first, 1);
  harness.message("a", "stream_append", [first, s1.index, 0, ["raw", "x", []]]);
  const second = suspend(harness, first);
  assert.deepEqual(register(harness, second, 0), s0);
  const third = suspend(harness, second);

  harness.restart();
  assert.deepEqual(register(harness, third, 0), s0);
  assert.deepEqual(register(harness, third, 1), { ...s1, head: 0 });
  assert.deepEqual(harness.get(`streams/${s1.id}`).attempts, [1, 3]);
});

test("the buffer and timeout in force are those of the latest registration", () => {
  const { harness, workspace } = setup();
  const first = producer(harness, workspace);
  const { id } = register(harness, first, 0);
  const second = suspend(harness, first);
  register(harness, second, 0, 5, 1000);
  const topic = harness.get(`streams/${id}`);
  assert.deepEqual([topic.buffer, topic.timeoutMs, topic.attempts], [5, 1000, [1, 2]]);
});

test("only an attempt registered on an open stream adds to it, once per sequence, and it closes once", () => {
  const { harness, workspace } = setup();
  const first = producer(harness, workspace);
  const { id } = register(harness, first, 0);
  harness.message("a", "stream_append", [first, 0, 0, ["raw", "a", []]]);
  harness.message("a", "stream_append", [first, 0, 0, ["raw", "again", []]]);
  const second = suspend(harness, first);
  // The suspended attempt no longer owns it, and the resuming one doesn't yet.
  harness.message("a", "stream_append", [first, 0, 1, ["raw", "stale", []]]);
  harness.message("a", "stream_append", [second, 0, 1, ["raw", "early", []]]);
  register(harness, second, 0);
  harness.message("a", "stream_append", [second, 0, 1, ["raw", "b", []]]);
  harness.message("a", "stream_close", [second, 0, null]);
  harness.message("a", "stream_append", [second, 0, 2, ["raw", "late", []]]);
  harness.now += 1;
  harness.message("a", "stream_close", [second, 0, ["E", "boom", []]]);

  const topic = harness.get(`streams/${id}`);
  assert.deepEqual(
    topic.items.map((i: any) => [i.sequence, i.value.data, i.attempt]),
    [[0, "a", 1], [1, "b", 2]],
  );
  assert.equal(topic.closure.reason, "complete");
  assert.equal(topic.closure.attempt, 2);
  assert.equal(topic.closure.error, null);
  assert.deepEqual(harness.closes, [], "nothing here is a protocol error");
});
