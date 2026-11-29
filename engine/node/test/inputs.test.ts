// Inputs: questions an execution asks, how they're answered, and what an
// answer has to be.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Harness, attemptOf, handle as executionHandle, inputHandle, raw, setup } from "./harness.ts";
import { attempts, coldSetup, coldState, gates } from "./scenarios.ts";

// A root execution that's asked a question, as a worker would.
function asked(harness: Harness, workspace: string) {
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  harness.call("a", 1, "submit_input", [root, "Name?", {}, null, null, null, null, null, null]);
  const input = harness.reply("a", 1)[2] as string;
  return { root, input, handle: { type: "input", id: input } };
}

test("a call parked on an input survives losing memory, and gets the answer", () => {
  const { harness, workspace } = setup();
  const { root, input, handle } = asked(harness, workspace);
  harness.call("a", 2, "select", [[handle], root, null, true, false]);
  assert.equal(harness.reply("a", 2), undefined);

  harness.restart();

  assert.deepEqual(harness.post("respond_input", { inputId: input, value: "Alice" }), {});
  assert.deepEqual(harness.reply("a", 2)[2], {
    winner: 0,
    status: "ok",
    value: ["raw", "Alice", []],
  });
});

test("a suspension on an input is released by dismissing it, after losing memory", () => {
  const { harness, workspace } = setup();
  const { root, input, handle } = asked(harness, workspace);
  harness.call("a", 2, "select", [[handle], root, 0, true, false]);
  harness.message("a", "notify_terminated", [[root]]);
  const [run, step] = root.split(":");
  const successor = `${run}:${step}:2`;
  assert.ok(!harness.executes("a").includes(successor), "held until it's answered");
  assert.deepEqual(gates(harness, workspace, "input"), { [successor]: [{ type: "input", inputId: input }] });
  assert.equal(harness.get(`workspaces/${workspace}/queue`)[successor].assignedAt, null);

  harness.restart();

  harness.post("dismiss_input", { inputId: input });
  assert.ok(harness.executes("a").includes(successor));
  harness.call("a", 3, "select", [[handle], successor, 0, false, false]);
  assert.deepEqual(harness.reply("a", 3)[2], { winner: 0, status: "dismissed" });
});

test("a suspension on an input is released by its answer, which the next attempt reads", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const input = harness.input("a", root);
  const polled = harness.select("a", root, [inputHandle(input)], { timeoutMs: 0, suspend: true });
  assert.deepEqual(harness.answer("a", polled), { value: null });
  harness.message("a", "notify_terminated", [[root]]);
  const next = attemptOf(root, 2);
  assert.ok(!harness.executes("a").includes(next));

  harness.post("respond_input", { inputId: input, value: "hello" });
  assert.ok(harness.executes("a").includes(next));
  assert.deepEqual(harness.answer("a", harness.select("a", next, [inputHandle(input)])), {
    value: { winner: 0, status: "ok", value: raw("hello") },
  });
});

test("an input is answered once, and only with what its schema allows", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const schema = JSON.stringify({ type: "object", required: ["n"], properties: { n: { type: "integer" } } });
  harness.call("a", 1, "submit_input", [root, "N?", {}, schema, "k", null, null, null, null]);
  const input = harness.reply("a", 1)[2] as string;
  harness.call("a", 2, "submit_input", [root, "N?", {}, schema, "k", null, null, null, null]);
  assert.equal(harness.reply("a", 2)[2], input, "the same key is the same input");

  assert.equal(harness.post("respond_input", { inputId: input, value: { n: "x" } }).error, "validation_failed");
  assert.deepEqual(harness.post("respond_input", { inputId: input, value: { n: 1 } }), {});
  assert.equal(harness.post("respond_input", { inputId: input, value: { n: 2 } }).error, "already_responded");
  assert.deepEqual(harness.post("get_input", { inputId: input }).response.value, { n: 1 });
});

test("a schema that would recurse forever, or can't be compiled, or backtracks badly, is refused", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const ask = (id: number, schema: unknown, initial: unknown = null) => {
    harness.call("a", id, "submit_input", [
      root, "?", {}, JSON.stringify(schema), null, null, null, initial, null,
    ]);
    return harness.sent.find((s) => s.conn === "a" && s.frame[1] === id && s.frame[0] !== 1)!
      .frame;
  };
  assert.equal(ask(1, { $ref: "#" }, {})[0], 3);
  assert.equal(ask(2, { anyOf: [{ $ref: "#" }, { $ref: "#/anyOf/0" }] }, 1)[0], 3);
  assert.equal(ask(3, { patternProperties: { "(": {} } })[0], 3);
  assert.equal(ask(4, { type: "string", pattern: "^(a+)+$" })[0], 3);
  assert.equal(ask(5, { patternProperties: { "^(a|aa)*$": {} } })[0], 3);
  assert.equal(ask(6, { type: "string", pattern: "(.)\\1" })[0], 3);
  // Nested deeply through references, it runs out of budget rather than stack.
  const n = { type: "array", items: { anyOf: [{ $ref: "#/$defs/n" }, { $ref: "#/$defs/n" }] } };
  let value: unknown = "x";
  for (let i = 0; i < 40; i++) value = [value];
  assert.equal(ask(7, { $defs: { n }, $ref: "#/$defs/n" }, value)[0], 3);
  assert.deepEqual(harness.closes, []);
  assert.equal(ask(8, { type: "string", pattern: "^[a-z]+(-[a-z]+)?$" })[0], 2);
});

test("a schema's keywords and an answer's keys are their own, not the prototype's", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const ask = (id: number, schema: unknown) => {
    harness.call("a", id, "submit_input", [
      root, "?", {}, JSON.stringify(schema), null, null, null, null, null,
    ]);
    return harness.reply("a", id)[2] as string;
  };
  const respond = (inputId: string, value: unknown) =>
    harness.post("respond_input", { inputId, value }).error;
  const closed = ask(1, { type: "object", additionalProperties: false });
  assert.equal(respond(closed, { constructor: 1 }), "validation_failed");
  assert.equal(respond(ask(2, { type: "object", required: ["toString"] }), {}), "validation_failed");
  assert.equal(respond(ask(3, { enum: [{ a: 1 }] }), { constructor: 1 }), "validation_failed");
});

test("an input asked for again by its key has to be the same question, or it's refused", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const input = harness.input("a", root, { key: "name", title: "Name", schema: { type: "string" } });
  assert.equal(
    harness.input("a", root, { key: "name", title: "Name", schema: { type: "string" } }),
    input,
  );
  const other = harness.call("a", "submit_input", [root, "Other?", {}, null, "name", null, null, null, null]);
  assert.deepEqual(harness.answer("a", other), { error: "input_mismatch" });
  assert.deepEqual(harness.closes, []);
});

test("an input is shown as it was asked, and then with its answer, which may be null", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const input = harness.input("a", root, {
    template: "Approve {item}?",
    placeholders: { item: raw("the plan") },
    schema: { type: ["boolean", "null"] },
    key: "approval",
    title: "Approval",
    actions: ["Approve", "Reject"],
    initial: true,
    requires: { team: ["ops"] },
  });
  assert.equal(input, `${root.split(":")[0]}/i1`, "numbered in its run");
  const asked = {
    key: "approval",
    template: "Approve {item}?",
    placeholders: { item: { type: "raw", data: "the plan", references: [] } },
    schema: JSON.stringify({ type: ["boolean", "null"] }),
    initial: true,
    title: "Approval",
    actions: ["Approve", "Reject"],
    requires: { team: ["ops"] },
    createdAt: harness.now,
    response: null,
  };
  assert.deepEqual(harness.post("get_input", { inputId: input }), asked);

  harness.now += 5;
  assert.deepEqual(harness.post("respond_input", { inputId: input, value: null }), {});
  assert.deepEqual(harness.post("get_input", { inputId: input }), {
    ...asked,
    response: { type: "value", createdAt: harness.now },
  });
  assert.deepEqual(harness.answer("a", harness.select("a", root, [inputHandle(input)])), {
    value: { winner: 0, status: "ok", value: raw(null) },
  });
  assert.deepEqual(harness.request("get_input", { inputId: `${root.split(":")[0]}/i9` }), {
    status: 404,
    body: { error: "not_found" },
  });
});

test("an initial value needs a schema, and has to fit it", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const ask = (schema: string | null, initial: unknown) =>
    harness.answer("a", harness.call("a", "submit_input", [root, "N?", {}, schema, null, null, null, initial, null]));
  assert.deepEqual(ask(null, { value: 1 }), { error: "invalid_initial: initial value requires a schema" });
  const schema = JSON.stringify({ type: "object", properties: { n: { type: "integer" } } });
  assert.match((ask(schema, { n: "x" }) as { error: string }).error, /^invalid_initial: /);
  assert.ok("value" in ask(schema, { n: 1 })!);
});

test("a poll on an unanswered input is answered with nothing and starts nothing, and once it's answered, with the answer", () => {
  const { harness, workspace } = setup();
  const { root, input, handle } = asked(harness, workspace);
  assert.deepEqual(harness.answer("a", harness.select("a", root, [handle], { timeoutMs: 0 })), { value: null });
  assert.equal(attempts(harness, root), 1);
  harness.post("respond_input", { inputId: input, value: "polled" });
  assert.deepEqual(harness.answer("a", harness.select("a", root, [handle], { timeoutMs: 0 })), {
    value: { winner: 0, status: "ok", value: raw("polled") },
  });
});

test("an input cancelled from the execution is answered as cancelled, for whoever waits, and can't be answered after", () => {
  const { harness, workspace } = setup();
  const { root, input, handle } = asked(harness, workspace);
  const waiting = harness.select("a", root, [handle]);
  assert.deepEqual(harness.answer("a", harness.call("a", "cancel", [[handle], root])), { value: null });
  assert.deepEqual(harness.answer("a", waiting), { value: { winner: 0, status: "cancelled" } });
  assert.deepEqual(harness.answer("a", harness.select("a", root, [handle])), {
    value: { winner: 0, status: "cancelled" },
  });
  assert.deepEqual(harness.request("respond_input", { inputId: input, value: "late" }), {
    status: 409,
    body: { error: "already_responded" },
  });
  assert.equal(harness.post("get_input", { inputId: input }).response.type, "cancelled");
  assert.equal(attempts(harness, root), 1, "the execution itself carries on");
});

test("an input asked again by its key, in a re-run of an archived run, is the one answered before", () => {
  const { harness, workspace } = coldSetup();
  harness.worker("a", workspace);
  const { runId, stepId, executionId } = harness.submit(workspace);
  const input = harness.input("a", executionId, { template: "Question?", key: "q1" });
  harness.post("respond_input", { inputId: input, value: "answer" });
  harness.finish("a", executionId, "done");
  harness.rotate();
  harness.settle();
  assert.ok(coldState(harness, runId).archived);
  harness.restart();

  assert.equal(harness.post("rerun_step", { workspaceId: workspace, stepId }).attempt, 2);
  const again = attemptOf(executionId, 2);
  assert.deepEqual(harness.executes("a"), [executionId, again]);
  assert.equal(harness.input("a", again, { template: "Question?", key: "q1" }), input);
  assert.deepEqual(harness.answer("a", harness.select("a", again, [inputHandle(input)])), {
    value: { winner: 0, status: "ok", value: raw("answer") },
  });
});

test("an input passed to a task reaches it as a reference to that input", () => {
  const { harness, workspace } = setup();
  harness.worker("a", workspace, ["ok", "child"], { concurrency: 0 });
  const root = harness.submit(workspace).executionId as string;
  const input = harness.input("a", root);
  harness.post("respond_input", { inputId: input, value: "hello" });
  const argument = ["raw", { type: "ref", index: 0 }, [["input", input]]];
  const child = harness.child("a", root, "child", [argument], { waitFor: [0] });
  assert.deepEqual(harness.executed("a", child)!.arguments, [argument]);
  const [run, step] = child.split(":");
  assert.deepEqual(harness.topic(workspace, run!).steps[`${run}:${step}`].arguments, [
    { type: "raw", data: { type: "ref", index: 0 }, references: [{ type: "input", inputId: input }] },
  ]);
  harness.finish("a", child, "got it");
  assert.deepEqual(harness.answer("a", harness.select("a", root, [executionHandle(child)])), {
    value: { winner: 0, status: "ok", value: raw("got it") },
  });
});
