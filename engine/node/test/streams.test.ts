// Streams: which stream a registration is given, what a producer's appends and
// closes are allowed to change, and what a subscription is sent and when.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, attemptOf, raw, setup, streamHandle } from "./harness.ts";
import { CACHE, attempts, commands, gates, parent, received, streaming } from "./scenarios.ts";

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

// A producer with its stream registered, and consumers, all on one worker
// that takes any number at once.
function readers(harness: Harness, workspace: string, count: number, buffer: number | null = null) {
  harness.worker("a", workspace, ["producer", "consumer"], { concurrency: 0 });
  const producer = harness.submit(workspace, "producer").executionId as string;
  const consumers = Array.from(
    { length: count },
    () => harness.submit(workspace, "consumer").executionId as string,
  );
  const { id } = harness.registerStream("a", producer, 0, { buffer });
  return { producer, consumers, stream: id };
}

// How an execution was recorded as ending.
const completion = (harness: Harness, workspace: string, id: string) =>
  harness.execution(workspace, id).completion?.kind ?? null;

// An error a producer's stream ends with, and as a consumer is told it.
const FRAMES = [["gen.py", 3, "produce", "raise ValueError"]];
const BOOM = { type: "ValueError", message: "boom", frames: FRAMES };

// A worker's close, as each of the ways a stream can be closed.
function close(harness: Harness, execution: string, idx: number, how: "complete" | "errored" | "timeout") {
  const params =
    how === "complete"
      ? [execution, idx, null]
      : how === "errored"
        ? [execution, idx, ["ValueError", "boom", FRAMES]]
        : // As the worker reports its idle timer firing.
          [execution, idx, null, "timeout"];
  harness.message("a", "stream_close", params);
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

test("a step's stream defaults are sent with each of its executions, in either spelling", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace, ["ok", "producer"]);
  const submitted = harness.submit(workspace, "producer", { streams: { buffer: 5, timeoutMs: 250 } });
  const child = harness.child("a", root, "producer", [], { streams: { buffer: 0, timeout_ms: 100 } });
  const unbounded = harness.child("a", root, "producer", [], { streams: { buffer: -1 } });
  assert.deepEqual(harness.executed("a", submitted.executionId)!.streams, { buffer: 5, timeout_ms: 250 });
  assert.deepEqual(harness.executed("a", child)!.streams, { buffer: 0, timeout_ms: 100 });
  assert.deepEqual(harness.executed("a", unbounded)!.streams, { buffer: null });
  assert.equal(harness.executed("a", root)!.streams, null);
});

test("an execution that has finished can't register a stream", () => {
  const { harness, workspace } = setup();
  const first = producer(harness, workspace);
  harness.finish("a", first);
  const id = harness.call("a", "stream_register", [first, 0, null, null]);
  assert.deepEqual(harness.answer("a", id), { error: "execution_completed" });
  const [run, step] = first.split(":");
  assert.deepEqual(harness.get(`streams/${run}:${step}_0`), { error: "not_found" });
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

test("a stream subscription survives losing memory before every event, with nothing sent twice", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.restart();
  harness.message("a", "stream_subscribe", [7, consumer, stream, 0, null, 4]);

  for (let sequence = 0; sequence < 20; sequence++) {
    harness.restart();
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
    if (sequence % 3 === 2) {
      // Acknowledges everything so far, as a consumer that's caught up would.
      const { items } = received(harness, 7);
      harness.restart();
      harness.message("a", "stream_ack", [consumer, 7, items.length, items.at(-1)]);
    }
  }
  harness.restart();
  harness.message("a", "stream_close", [producer, 0, null]);
  for (let round = 0; round < 10 && received(harness, 7).closed.length === 0; round++) {
    const { items } = received(harness, 7);
    harness.restart();
    harness.message("a", "stream_ack", [consumer, 7, items.length, items.at(-1)]);
  }

  const { items, closed } = received(harness, 7);
  assert.deepEqual(items, [...Array(20).keys()]);
  assert.deepEqual(closed, [[consumer, 7, "complete", null]]);
});

test("delivery within a consumer's window writes nothing per item, and a restart still finds its place", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  for (let sequence = 0; sequence < 10; sequence++) {
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
    harness.message("a", "stream_ack", [consumer, 1, sequence + 1, sequence]);
  }
  const row = harness.sql.get<{ cursor: number; delivered: number }>(
    "SELECT cursor, delivered FROM stream_subscriptions",
  )!;
  assert.deepEqual({ ...row }, { cursor: 0, delivered: 0 }, "as it was when it started");

  harness.restart();
  harness.message("a", "stream_append", [producer, 0, 10, ["raw", 10, []]]);
  assert.deepEqual(received(harness, 1).items, [...Array(11).keys()]);
});

test("a lockstep producer is given one item's credit per acknowledgement, across losing memory", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace, 0);
  assert.deepEqual(commands(harness, "stream_demand"), [], "nothing until someone reads");
  harness.restart();
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  assert.deepEqual(commands(harness, "stream_demand"), [[producer, 0, 1]]);

  for (let sequence = 0; sequence < 5; sequence++) {
    harness.restart();
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
    assert.equal(commands(harness, "stream_demand").length, sequence + 1, "not for delivery alone");
    harness.restart();
    harness.message("a", "stream_ack", [consumer, 1, sequence + 1, sequence]);
    assert.deepEqual(commands(harness, "stream_demand").at(-1), [producer, 0, 1]);
    assert.equal(commands(harness, "stream_demand").length, sequence + 2);
  }
  assert.deepEqual(received(harness, 1).items, [0, 1, 2, 3, 4]);
});

test("a close held back for a slow consumer is still delivered after losing memory", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  for (let sequence = 0; sequence < 3; sequence++) {
    harness.message("a", "stream_append", [producer, 0, sequence, ["raw", sequence, []]]);
  }
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.finish("a", producer);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 1]);
  assert.deepEqual(received(harness, 1), { items: [0], closed: [] });

  harness.restart();
  harness.message("a", "stream_ack", [consumer, 1, 1, 0]);
  assert.deepEqual(received(harness, 1), { items: [0, 1], closed: [] });
  harness.restart();
  harness.message("a", "stream_ack", [consumer, 1, 2, 1]);
  assert.deepEqual(received(harness, 1).items, [0, 1, 2]);
  assert.deepEqual(received(harness, 1).closed, [[consumer, 1, "complete", null]]);
});

test("a consumer suspended on a stream is released by the item, after losing memory", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace, 0);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", 0, []]]);
  harness.message("a", "suspend", [consumer, null, { stream_id: stream, sequence: 1 }]);
  harness.message("a", "notify_terminated", [[consumer]]);
  assert.deepEqual(commands(harness, "stream_timer_pause"), [[producer, 0, true]]);
  // Its wait is demand, though it no longer has a subscription to acknowledge
  // with: the second item's credit, beside the first's given when it subscribed.
  assert.deepEqual(commands(harness, "stream_demand"), [[producer, 0, 1], [producer, 0, 1]]);
  const before = harness.executes("a").length;

  harness.restart();
  harness.message("a", "stream_append", [producer, 0, 1, ["raw", 1, []]]);
  const [run] = consumer.split(":");
  assert.equal(harness.executes("a").length, before + 1);
  assert.equal(harness.executes("a").at(-1), `${run}:1:2`);
  assert.deepEqual(commands(harness, "stream_timer_pause").at(-1), [producer, 0, false]);
});

test("a suspended producer's stream is paused, and carried on by the attempt that resumes it", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  const [run] = producer.split(":");
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", 0, []]]);
  harness.message("a", "suspend", [producer, null]);
  harness.message("a", "notify_terminated", [[producer]]);
  assert.deepEqual(received(harness, 1).closed, []);
  // One that starts reading while it's paused is sent what's there, and waits.
  harness.message("a", "stream_subscribe", [2, consumer, stream, 0, null, 16]);
  assert.deepEqual(received(harness, 2), { items: [0], closed: [] });

  harness.restart();
  const resumed = harness.executes("a").at(-1)!;
  assert.equal(resumed, `${run}:1:2`);
  harness.call("a", 2, "stream_register", [resumed, 0]);
  assert.deepEqual(harness.reply("a", 2)[2], { id: stream, index: 0, head: 0 });
  harness.restart();
  harness.message("a", "stream_append", [resumed, 0, 1, ["raw", 1, []]]);
  harness.finish("a", resumed);
  assert.deepEqual(received(harness, 1).items, [0, 1]);
  assert.deepEqual(received(harness, 2).items, [0, 1]);
  // Finishing with its stream open means it died draining it.
  assert.deepEqual(received(harness, 1).closed, [[consumer, 1, "crashed", null]]);
  const streams = harness.topic(workspace, run!).steps[`${run}:1`].streams;
  assert.deepEqual(streams["0"].attempts, [1, 2]);
  assert.equal(streams["0"].closedBy, 2);
  assert.equal(streams["0"].reason, "crashed");
});

test("a closed stream's producer isn't remembered", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_ack", [consumer, 1, 0, -1]);
  const producers = (harness.engine as any).state.producers as Map<string, unknown>;
  assert.equal(producers.has(stream), false);
});

test("consumers whose subscriptions share an id are each sent their own items, from where each started", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["producer", "consumer"], { concurrency: 0 });
  const producer = harness.submit(workspace, "producer").executionId as string;
  const first = harness.submit(workspace, "consumer").executionId as string;
  const second = harness.submit(workspace, "consumer").executionId as string;
  const { id } = harness.registerStream("a", producer, 0);
  harness.message("a", "stream_subscribe", [1, first, id, 0, null, 16]);
  harness.message("a", "stream_subscribe", [1, second, id, 1, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, ["raw", "a", []]]);
  harness.message("a", "stream_append", [producer, 0, 1, ["raw", "b", []]]);
  harness.message("a", "stream_close", [producer, 0, null]);

  assert.deepEqual(harness.delivered(first, 1), {
    items: [[0, ["raw", "a", []]], [1, ["raw", "b", []]]],
    closed: [["complete", null]],
  });
  assert.deepEqual(harness.delivered(second, 1), {
    items: [[1, ["raw", "b", []]]],
    closed: [["complete", null]],
  });
});

test("a lockstep producer is given credit at the pace of its slowest consumer", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["producer", "consumer"], { concurrency: 0 });
  const producer = harness.submit(workspace, "producer").executionId as string;
  const fast = harness.submit(workspace, "consumer").executionId as string;
  const slow = harness.submit(workspace, "consumer").executionId as string;
  const { id } = harness.registerStream("a", producer, 0, { buffer: 0 });
  harness.message("a", "stream_subscribe", [1, fast, id, 0, null, 16]);
  harness.message("a", "stream_subscribe", [1, slow, id, 0, null, 16]);
  assert.deepEqual(harness.demands(producer), [[0, 1]]);

  harness.message("a", "stream_append", [producer, 0, 0, ["raw", "a", []]]);
  harness.message("a", "stream_ack", [fast, 1, 1, 0]);
  assert.deepEqual(harness.demands(producer), [[0, 1]], "not while one hasn't caught up");
  harness.message("a", "stream_ack", [slow, 1, 1, 0]);
  assert.deepEqual(harness.demands(producer), [[0, 1], [0, 1]]);
});

test("a worker's close reaches subscribers as it was given, whether they were reading then or came after the producer had gone", () => {
  const { harness, workspace } = setup();
  const {
    producer,
    consumers: [live, late],
    stream,
  } = readers(harness, workspace, 2, 0);
  const s1 = harness.registerStream("a", producer, 1, { buffer: 0 });
  const s2 = harness.registerStream("a", producer, 2, { buffer: 0 });
  const streams = [stream, s1.id, s2.id];
  const hows = ["complete", "errored", "timeout"] as const;
  streams.forEach((id, i) => harness.message("a", "stream_subscribe", [i, live, id, 0, null, 16]));
  hows.forEach((how, i) => {
    harness.message("a", "stream_append", [producer, i, 0, raw(how)]);
    close(harness, producer, i, how);
  });
  harness.finish("a", producer);
  const granted = harness.demands(producer);
  streams.forEach((id, i) => harness.message("a", "stream_subscribe", [i, late!, id, 0, null, 16]));

  const closures = [["complete", null], ["errored", BOOM], ["timeout", null]];
  hows.forEach((how, i) => {
    const expected = { items: [[0, raw(how)]], closed: [closures[i]] };
    assert.deepEqual(harness.delivered(live!, i), expected);
    assert.deepEqual(harness.delivered(late!, i), expected);
  });
  assert.deepEqual(harness.demands(producer), granted, "a producer that's gone is owed nothing");
});

test("a stride sends only the sequences it selects, and one with a stop is complete once it's passed, though the stream is open", () => {
  const strides = [
    { stride: { start: 1, stop: 3, step: 1 }, sent: [1, 2] },
    { stride: { start: 1, stop: null, step: 3 }, sent: [1, 4, 7] },
    { stride: { start: 0, stop: 6, step: 2 }, sent: [0, 2, 4] },
  ];
  for (const { stride, sent } of strides) {
    for (const late of [false, true]) {
      const { harness, workspace } = setup();
      const {
        producer,
        consumers: [consumer],
        stream,
      } = readers(harness, workspace, 1);
      const subscribe = () =>
        harness.message("a", "stream_subscribe", [1, consumer, stream, 0, stride, 16]);
      if (!late) subscribe();
      for (let sequence = 0; sequence < 9; sequence++) {
        harness.message("a", "stream_append", [producer, 0, sequence, raw(sequence * 10)]);
      }
      if (late) subscribe();
      const items = sent.map((sequence) => [sequence, raw(sequence * 10)]);
      const done = [["complete", null]];
      const label = `${JSON.stringify(stride)}${late ? ", late" : ""}`;
      const closed = stride.stop === null ? [] : done;
      assert.deepEqual(harness.delivered(consumer!, 1), { items, closed }, label);
      harness.message("a", "stream_close", [producer, 0, null]);
      assert.deepEqual(harness.delivered(consumer!, 1), { items, closed: done }, label);
    }
  }
});

test("a strided subscription is held to its window, and what its stride skips costs it nothing", () => {
  const { harness, workspace } = setup();
  const {
    producer,
    consumers: [consumer],
    stream,
  } = readers(harness, workspace, 1);
  for (let sequence = 0; sequence < 6; sequence++) {
    harness.message("a", "stream_append", [producer, 0, sequence, raw(sequence)]);
  }
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, { start: 0, stop: null, step: 2 }, 2]);
  assert.deepEqual(harness.delivered(consumer!, 1).items, [[0, raw(0)], [2, raw(2)]]);
  harness.message("a", "stream_ack", [consumer, 1, 1, 0]);
  assert.deepEqual(harness.delivered(consumer!, 1).items, [[0, raw(0)], [2, raw(2)], [4, raw(4)]]);
});

test("a lockstep producer is given credit past the items a consumer's stride skips", () => {
  const { harness, workspace } = setup();
  const {
    producer,
    consumers: [consumer],
    stream,
  } = readers(harness, workspace, 1, 0);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, { start: 1, stop: null, step: 2 }, 16]);
  assert.deepEqual(harness.demands(producer), [[0, 1]]);
  harness.message("a", "stream_append", [producer, 0, 0, raw("skip")]);
  assert.deepEqual(harness.demands(producer), [[0, 1], [0, 1]]);
  harness.message("a", "stream_append", [producer, 0, 1, raw("take")]);
  assert.deepEqual(harness.delivered(consumer!, 1).items, [[1, raw("take")]]);
  assert.equal(harness.demands(producer).length, 2, "not until it's acknowledged");
  harness.message("a", "stream_ack", [consumer, 1, 1, 1]);
  assert.deepEqual(harness.demands(producer), [[0, 1], [0, 1], [0, 1]]);
});

test("a consumer that unsubscribes or finishes is sent nothing more, and stops holding back a lockstep producer", () => {
  for (const leave of ["unsubscribe", "finish"]) {
    const { harness, workspace } = setup();
    const {
      producer,
      consumers: [fast, slow],
      stream,
    } = readers(harness, workspace, 2, 0);
    harness.message("a", "stream_subscribe", [1, fast, stream, 0, null, 16]);
    harness.message("a", "stream_subscribe", [1, slow, stream, 0, null, 16]);
    harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
    harness.message("a", "stream_ack", [fast, 1, 1, 0]);
    assert.deepEqual(harness.demands(producer), [[0, 1]], leave);

    if (leave === "unsubscribe") harness.message("a", "stream_unsubscribe", [slow, 1]);
    else harness.finish("a", slow!);
    assert.deepEqual(harness.demands(producer), [[0, 1], [0, 1]], leave);
    harness.message("a", "stream_append", [producer, 0, 1, raw(1)]);
    harness.message("a", "stream_close", [producer, 0, null]);
    assert.deepEqual(harness.delivered(fast!, 1), {
      items: [[0, raw(0)], [1, raw(1)]],
      closed: [["complete", null]],
    });
    assert.deepEqual(harness.delivered(slow!, 1), { items: [[0, raw(0)]], closed: [] }, leave);
  }
});

test("a bounded producer may run its buffer ahead before anyone reads, and an unbounded one is never sent credit", () => {
  const { harness, workspace } = setup();
  const {
    producer,
    consumers: [consumer],
  } = readers(harness, workspace, 1, 5);
  assert.deepEqual(harness.demands(producer), [[0, 5]]);
  const unbounded = harness.registerStream("a", producer, 1);
  harness.message("a", "stream_subscribe", [1, consumer, unbounded.id, 0, null, 1]);
  for (let sequence = 0; sequence < 3; sequence++) {
    harness.message("a", "stream_append", [producer, 1, sequence, raw(sequence)]);
    harness.message("a", "stream_ack", [consumer, 1, sequence + 1, sequence]);
  }
  assert.deepEqual(harness.delivered(consumer!, 1).items.length, 3);
  assert.deepEqual(harness.demands(producer), [[0, 5]]);
});

test("a close is held back from a subscriber short of credit until it has been sent everything before it", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  for (let sequence = 0; sequence < 3; sequence++) {
    harness.message("a", "stream_append", [producer, 0, sequence, raw(sequence)]);
  }
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 1]);
  harness.message("a", "stream_close", [producer, 0, null]);
  harness.finish("a", producer);
  assert.deepEqual(received(harness, 1), { items: [0], closed: [] });
  harness.message("a", "stream_ack", [consumer, 1, 1, 0]);
  assert.deepEqual(received(harness, 1), { items: [0, 1], closed: [] });
  harness.message("a", "stream_ack", [consumer, 1, 2, 1]);
  assert.deepEqual(received(harness, 1), { items: [0, 1, 2], closed: [[consumer, 1, "complete", null]] });
});

test("subscribing to a stream that doesn't exist is answered at once with a close saying so", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["consumer"]);
  const consumer = harness.submit(workspace, "consumer").executionId as string;
  const [run] = consumer.split(":");
  const missing = ["00000000:0:0", "nosuchrun:1_0", `${run}:1_0`];
  missing.forEach((stream, i) => {
    harness.message("a", "stream_subscribe", [i, consumer, stream, 0, null, 16]);
    const closed = [["stream_not_found", null]];
    assert.deepEqual(harness.delivered(consumer, i), { items: [], closed }, stream);
  });
});

test("a run's topic shows each of a step's streams: when it opened and closed, who produced into it, and how it ended", () => {
  const { harness, workspace } = setup();
  const first = producer(harness, workspace);
  const [run] = first.split(":");
  const opened = harness.now;
  register(harness, first, 0);
  register(harness, first, 1, 0);
  register(harness, first, 2, null, 120);
  harness.now += 5;
  close(harness, first, 0, "complete");
  close(harness, first, 1, "errored");
  close(harness, first, 2, "timeout");
  harness.finish("a", first);

  const shown = (idx: number, o: object) => ({
    id: `${run}:1_${idx}`,
    index: idx,
    position: idx,
    workspaceId: workspace,
    buffer: null,
    timeoutMs: null,
    openedAt: opened,
    attempts: [1],
    closedAt: opened + 5,
    closedBy: 1,
    error: null,
    ...o,
  });
  assert.deepEqual(harness.topic(workspace, run!).steps[`${run}:1`].streams, {
    "0": shown(0, { reason: "complete" }),
    "1": shown(1, {
      buffer: 0,
      reason: "errored",
      error: {
        type: "ValueError",
        message: "boom",
        frames: [{ file: "gen.py", line: 3, name: "produce", code: "raise ValueError" }],
      },
    }),
    "2": shown(2, { timeoutMs: 120, reason: "timeout" }),
  });
});

test("an attempt that ends with its stream open closes it by how it ended, and one that returned a value is taken to have crashed", () => {
  const endings = [
    { kind: "crashed", error: null, end: (h: Harness, id: string) => h.finish("a", id) },
    {
      kind: "errored",
      error: BOOM,
      end: (h: Harness, id: string) =>
        h.fail("a", id, { type: "ValueError", message: "boom", frames: FRAMES }),
    },
    { kind: "cancelled", error: null, end: (h: Harness, id: string, w: string) => h.cancel(w, id) },
    { kind: "timeout", error: null, end: (h: Harness, id: string) => h.timeout("a", id) },
  ];
  for (const { kind, error, end } of endings) {
    const { harness, workspace } = setup();
    const { producer, consumer, stream } = streaming(harness, workspace);
    harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
    harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
    end(harness, producer, workspace);
    const delivered = { items: [[0, raw(0)]], closed: [[kind, error]] };
    assert.deepEqual(harness.delivered(consumer, 1), delivered, kind);
    assert.equal(completion(harness, workspace, producer), kind);
    assert.equal(harness.get(`streams/${stream}`).closure.reason, kind);
  }
});

test("each iteration of a recurrent producer closes its stream, and the next starts a fresh one", () => {
  const { harness, workspace } = setup();
  const root = parent(harness, workspace, ["ok", "ticker", "consumer"]);
  const first = harness.child("a", root, "ticker", [], { recurrent: true });
  const stream = harness.registerStream("a", first, 0);
  harness.message("a", "stream_append", [first, 0, 0, raw("tick-0")]);
  const consumer = harness.submit(workspace, "consumer").executionId as string;
  harness.message("a", "stream_subscribe", [1, consumer, stream.id, 0, null, 16]);
  harness.finish("a", first, null);
  assert.deepEqual(harness.delivered(consumer, 1), {
    items: [[0, raw("tick-0")]],
    closed: [["recurred", null]],
  });

  const second = attemptOf(first, 2);
  assert.equal(harness.executes("a").at(-1), second);
  const [run, step] = first.split(":");
  assert.deepEqual(harness.registerStream("a", second, 0), { id: `${run}:${step}_1`, index: 1, head: -1 });
  const before = harness.mark();
  harness.message("a", "stream_append", [second, 1, 0, raw("tick-1")]);
  assert.deepEqual(harness.since(before), [], "the old subscription doesn't follow it");
});

test("an execution that returns a value is recorded by how its streams closed, an error outranking a timeout, and only an error is retried", () => {
  const cases = [
    { closes: ["complete"], kind: "succeeded" },
    { closes: ["errored"], kind: "stream_errored" },
    { closes: ["timeout"], kind: "stream_timeout" },
    { closes: ["timeout", "errored"], kind: "stream_errored" },
    { closes: ["errored", "timeout"], kind: "stream_errored" },
  ] as const;
  for (const { closes, kind } of cases) {
    const { harness, workspace } = setup();
    harness.worker("a", workspace, ["producer"]);
    const retries = { limit: 1, backoffMinMs: 0, backoffMaxMs: 0 };
    const first = harness.submit(workspace, "producer", { retries }).executionId as string;
    closes.forEach((how, i) => {
      register(harness, first, i);
      close(harness, first, i, how);
    });
    harness.finish("a", first, "v");
    const label = closes.join(", ");
    assert.equal(completion(harness, workspace, first), kind, label);
    assert.equal(harness.execution(workspace, first).result.value.data, "v", label);
    assert.equal(attempts(harness, first), kind === "stream_errored" ? 2 : 1, label);
  }
});

test("an execution whose stream errored or timed out isn't reused, by cache or by memo, where a clean one is", () => {
  for (const how of ["complete", "errored", "timeout"] as const) {
    for (const reuse of ["cache", "memo"]) {
      const { harness, workspace } = setup();
      const root = parent(harness, workspace, ["ok", "produce"]);
      const options = reuse === "cache" ? { cache: CACHE } : { memo: true };
      const first = harness.child("a", root, "produce", [raw(1)], options);
      register(harness, first, 0);
      close(harness, first, 0, how);
      harness.finish("a", first, "v");
      const second = harness.child("a", root, "produce", [raw(1)], options);
      const reused = second === first || !harness.executes("a").includes(second);
      assert.equal(reused, how === "complete", `${how} by ${reuse}`);
    }
  }
});

test("a consumer suspended on a stream is released by its closing, and isn't held for a sequence that's already there", () => {
  for (const already of [false, true]) {
    const { harness, workspace } = setup();
    const { producer, consumer, stream } = streaming(harness, workspace);
    harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
    if (already) harness.message("a", "stream_append", [producer, 0, 1, raw(1)]);
    const successor = harness.suspend("a", consumer, { stream: { id: stream, sequence: 1 } });
    if (already) {
      assert.equal(harness.executes("a").at(-1), successor);
      continue;
    }
    assert.ok(!harness.executes("a").includes(successor));
    assert.deepEqual(Object.keys(gates(harness, workspace, "stream")), [successor]);
    harness.message("a", "stream_close", [producer, 0, null]);
    assert.equal(harness.executes("a").at(-1), successor);
  }
});

test("a select on a stream says whether it has reached a sequence, and a closed stream has reached every one", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
  const poll = (sequence: number) =>
    harness.answer("a", harness.select("a", consumer, [streamHandle(stream, sequence)], { timeoutMs: 0 }));
  const reached = { value: { winner: 0, status: "ok" } };
  assert.deepEqual(poll(0), reached);
  assert.deepEqual(poll(1), { value: null });

  const waiting = harness.select("a", consumer, [streamHandle(stream, 1)]);
  assert.equal(harness.answer("a", waiting), undefined);
  harness.message("a", "stream_append", [producer, 0, 1, raw(1)]);
  assert.deepEqual(harness.answer("a", waiting), reached);

  assert.deepEqual(poll(5), { value: null });
  harness.message("a", "stream_close", [producer, 0, null]);
  assert.deepEqual(poll(5), reached);
  const [run] = producer.split(":");
  assert.deepEqual(
    harness.answer("a", harness.select("a", consumer, [streamHandle(`${run}:1_9`, 0)], { timeoutMs: 0 })),
    { error: "not_found" },
  );
});

test("a lockstep producer that resumes while its consumer is suspended on the stream is given credit for the item it waits for", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace, 0);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
  harness.message("a", "stream_ack", [consumer, 1, 1, 0]);
  const waiting = harness.suspend("a", consumer, { stream: { id: stream, sequence: 1 } });
  const resumed = harness.suspend("a", producer);

  const registered = harness.registerStream("a", resumed, 0, { buffer: 0 });
  assert.deepEqual(registered, { id: stream, index: 0, head: 0 });
  assert.deepEqual(commands(harness, "stream_demand").at(-1), [resumed, 0, 1]);
  assert.deepEqual(commands(harness, "stream_timer_pause").at(-1), [resumed, 0, true]);
  harness.message("a", "stream_append", [resumed, 0, 1, raw(1)]);
  assert.equal(harness.executes("a").at(-1), waiting);
});

test("a re-run of a suspended producer carries on its paused stream, and a re-run of a live one starts a fresh stream", () => {
  for (const suspended of [true, false]) {
    const { harness, workspace } = setup();
    const { producer, consumer, stream } = streaming(harness, workspace);
    const [run] = producer.split(":");
    harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
    harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
    if (suspended) harness.suspend("a", producer, { executeAfter: harness.now + 3_600_000 });
    const { attempt } = harness.post("rerun_step", { workspaceId: workspace, stepId: `${run}:1` });
    if (!suspended) {
      assert.deepEqual(harness.aborts("a"), [producer]);
      // It holds its slot until its worker says it's stopped.
      harness.message("a", "notify_terminated", [[producer]]);
    }
    const rerun = attemptOf(producer, attempt);
    assert.equal(harness.executes("a").at(-1), rerun);

    const registered = harness.registerStream("a", rerun, 0);
    if (suspended) {
      assert.deepEqual(registered, { id: stream, index: 0, head: 0 });
      harness.message("a", "stream_append", [rerun, 0, 1, raw(1)]);
      assert.deepEqual(harness.delivered(consumer, 1), { items: [[0, raw(0)], [1, raw(1)]], closed: [] });
    } else {
      assert.deepEqual(registered, { id: `${run}:1_1`, index: 1, head: -1 });
      const closed = [["cancelled", null]];
      assert.deepEqual(harness.delivered(consumer, 1), { items: [[0, raw(0)]], closed });
    }
  }
});

test("cancelling a suspended producer's pending attempt closes its paused stream as cancelled", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
  const pending = harness.suspend("a", producer, { executeAfter: harness.now + 3_600_000 });
  harness.cancel(workspace, pending);
  assert.deepEqual(harness.delivered(consumer, 1), { items: [[0, raw(0)]], closed: [["cancelled", null]] });
  assert.equal(harness.get(`streams/${stream}`).closure.attempt, 2);
});

test("a re-run in a derived workspace starts its own stream, leaving the base's paused one open", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace, ["producer"]);
  harness.worker("b", derived, ["producer"]);
  const { stepId, executionId: first } = harness.submit(workspace, "producer");
  const { id } = harness.registerStream("a", first, 0);
  harness.message("a", "stream_append", [first, 0, 0, raw(0)]);
  harness.suspend("a", first, { executeAfter: harness.now + 3_600_000 });

  harness.post("rerun_step", { workspaceId: derived, stepId });
  const rerun = harness.executes("b").at(-1)!;
  assert.deepEqual(harness.registerStream("b", rerun, 0), { id: `${stepId}_1`, index: 1, head: -1 });
  harness.message("b", "stream_close", [rerun, 1, null]);
  harness.finish("b", rerun);
  assert.equal(harness.get(`streams/${id}`).closure, null);
});

test("a consumer's dependency on a stream reaches open topics, for each of its attempts", () => {
  const { harness, workspace } = setup();
  const { producer, consumer, stream } = streaming(harness, workspace);
  const [run] = consumer.split(":");
  harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
  const runs = harness.subscribe("t", 1, `workspaces/${workspace}/runs/${run}`);
  const opened = harness.subscribe("t", 2, `workspaces/${workspace}/runs/${run}/executions/${consumer}`);

  harness.message("a", "stream_subscribe", [1, consumer, stream, 0, null, 16]);
  const second = harness.suspend("a", consumer, { stream: { id: stream, sequence: 1 } });
  harness.message("a", "stream_append", [producer, 0, 1, raw(1)]);
  assert.equal(harness.executes("a").at(-1), second);
  harness.message("a", "stream_subscribe", [1, second, stream, 0, null, 16]);
  harness.finish("a", second);

  const expected = {
    [stream]: { type: "stream", streamId: stream, module: "test", target: "producer", pending: false },
  };
  const step = `${run}:1`;
  assert.deepEqual(runs().steps[step].executions["2"].dependencies, expected);
  assert.deepEqual(opened().steps[step].executions["1"].dependencies, expected);
  assert.deepEqual(harness.topic(workspace, run!).steps[step].executions["2"].dependencies, expected);
});

test("a consumer's worker that reconnects is sent what it missed once it re-subscribes with its own counts, within its window", () => {
  for (const losingMemory of [false, true]) {
    const { harness, workspace } = setup();
    harness.worker("a", workspace, ["producer"]);
    const session = harness.worker("b", workspace, ["consumer"]);
    const producer = harness.submit(workspace, "producer").executionId as string;
    const consumer = harness.submit(workspace, "consumer").executionId as string;
    const { id } = harness.registerStream("a", producer, 0);
    harness.message("b", "stream_subscribe", [1, consumer, id, 0, null, 2]);
    harness.message("a", "stream_append", [producer, 0, 0, raw(0)]);
    harness.message("a", "stream_append", [producer, 0, 1, raw(1)]);
    harness.message("b", "stream_ack", [consumer, 1, 1, 0]);

    harness.disconnect("b");
    harness.message("a", "stream_append", [producer, 0, 2, raw(2)]);
    harness.message("a", "stream_append", [producer, 0, 3, raw(3)]);
    if (losingMemory) harness.restart();
    const before = harness.mark();
    harness.reconnect("c", workspace, session);
    // A re-sent subscription without counts is taken to be one it already has.
    harness.message("c", "stream_subscribe", [1, consumer, id, 2, null, 2]);
    const items = harness.since(before, "c").filter((f) => f[0] === 1 && f[1].command === "stream_items");
    assert.deepEqual(items, [], `${losingMemory}`);

    const progress = { delivered: 2, acked_count: 1, acked_seq: 0 };
    harness.message("c", "stream_subscribe", [1, consumer, id, 2, null, 2, progress]);
    // Its window holds two, and one it was sent before it went is still
    // unacknowledged, so only one of the two it missed.
    assert.deepEqual(harness.delivered(consumer, 1).items, [[0, raw(0)], [1, raw(1)], [2, raw(2)]]);
    harness.message("a", "stream_close", [producer, 0, null]);
    harness.message("c", "stream_ack", [consumer, 1, 2, 1]);
    assert.deepEqual(harness.delivered(consumer, 1), {
      items: [0, 1, 2, 3].map((sequence) => [sequence, raw(sequence)]),
      closed: [["complete", null]],
    });
  }
});
