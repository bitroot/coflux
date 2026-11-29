// What topics send: values kept up to date by the smallest updates that get there,
// and the workspace-level topics' values.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Json, type TopicSource, Topics } from "../../core/src/topics.ts";
import { Harness, setup } from "./harness.ts";

// A topic over a value the test changes, and the updates it sends for a change.
function held(initial: Json, source: Partial<TopicSource> = {}) {
  let value = initial;
  const frames: any[] = [];
  const topics = new Topics(
    () => ({
      root: [],
      full: () => value,
      part: (key) => (value as any)?.[key],
      ...source,
    }),
    (effect) => {
      if (effect.type === "send") frames.push(JSON.parse(effect.frame));
    },
    () => 0,
    () => false,
  );
  topics.message("c", JSON.stringify([2, 1, "x"]));
  return (next: Json, ...keys: (string | undefined)[]) => {
    value = next;
    for (const key of keys) topics.touch("x", key);
    frames.length = 0;
    topics.flush();
    const updates = frames.flatMap((frame) => (frame[0] === 3 ? frame[2] : []));
    return updates.sort((a: Json, b: Json) => (JSON.stringify(a) < JSON.stringify(b) ? -1 : 1));
  };
}

test("an entry that's gone is unset, and one that never was sends nothing", () => {
  const change = held({ a: { x: 1 } });
  assert.deepEqual(change({}, "a", "b"), [[1, [], "a"]]);
});

test("a field that becomes null is set to null, not unset", () => {
  const change = held({ a: { x: 1, active: "running" } });
  assert.deepEqual(change({ a: { x: 1, active: null } }, "a"), [[0, ["a", "active"], null]]);
});

test("only what changed is sent: keys that leave are unset, new ones set, and lists replaced whole", () => {
  const before = { x: 1, y: { z: 1, w: 2 }, l: [1], gone: true };
  const after = { x: 1, y: { z: 2 }, l: [1, 2], n: 3 };
  const expected = [
    [0, ["steps", "a", "l"], [1, 2]],
    [0, ["steps", "a", "n"], 3],
    [0, ["steps", "a", "y", "z"], 2],
    [1, ["steps", "a", "y"], "w"],
    [1, ["steps", "a"], "gone"],
  ];
  // Whether the entry is rebuilt alone or the whole value is.
  const entry = held({ steps: { a: before } }, { root: ["steps"], part: () => after });
  assert.deepEqual(entry({ steps: { a: after } }, "a"), expected);
  const whole = held({ steps: { a: before } }, { part: undefined });
  assert.deepEqual(whole({ steps: { a: after } }, undefined), expected);
});

test("a whole value that becomes null is set to null", () => {
  const change = held({ x: 1 }, { part: undefined });
  assert.deepEqual(change(null, undefined), [[0, [], null]]);
});

// Every workspace-level topic, subscribed to, and checked against what it would
// be built as afresh.
function watch(harness: Harness, workspace: string) {
  const paths = [
    `workspaces/${workspace}/queue`,
    `workspaces/${workspace}/modules`,
    `workspaces/${workspace}/workflows/test/ok`,
    `workspaces/${workspace}/runs`,
    `workspaces/${workspace}/manifests`,
    `workspaces/${workspace}/sessions`,
    `workspaces/${workspace}/executions`,
    `workspaces/${workspace}/catalog`,
    `workspaces/${workspace}/inputs`,
    "workspaces",
    "tokens",
  ];
  const held = paths.map((path, channel) => harness.subscribe("t", channel, path));
  return (when: string) => {
    for (const [i, path] of paths.entries()) {
      assert.deepEqual(held[i]!(), harness.get(path), `${path}, ${when}`);
    }
    return Object.fromEntries(paths.map((path, i) => [path.split("/").at(-1)!, held[i]!()]));
  };
}

const MANIFEST = { parameters: [{ name: "x" }], waitFor: [], delayMs: 0, instruction: "Run it" };

test("the workspace topics, kept up to date, match what they'd be built as afresh", () => {
  // Tokens need a secret to be signed with.
  const harness = new Harness(false, { secret: "engine-secret" });
  const { id: workspace } = harness.post("create_workspace", { name: "default" });
  harness.post("register_manifests", { workspaceId: workspace, manifests: { test: { ok: MANIFEST } } });
  const check = watch(harness, workspace);
  check("at first");

  harness.worker("a", workspace, ["ok", "child"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 1]);
  const { runId: run, executionId: root } = harness.submit(workspace);
  let topics = check("with the root running");
  assert.ok(topics["queue"][root].assignedAt);
  assert.deepEqual(topics["modules"].test.workflows.ok.activeRuns, { [run]: "running" });
  assert.equal(topics["ok"].runs[run].active, "running");
  assert.deepEqual(topics["runs"][run], {
    ...topics["ok"].runs[run],
    module: "test",
    target: "ok",
  });

  // One child waits for the slot, the other for the first.
  const child = harness.child("a", 1, root, "child", []);
  const waiter = harness.child("a", 2, root, "child", [["raw", null, [["execution", child]]]], {
    waitFor: [0],
  });
  topics = check("with children waiting");
  assert.equal(topics["queue"][child].assignedAt, null);
  assert.deepEqual(topics["queue"][waiter].dependencies, [{ type: "execution", executionId: child }]);

  harness.finish("a", root, "done");
  topics = check("once the root's done");
  assert.ok(!(root in topics["queue"]));
  assert.ok(topics["queue"][child].assignedAt);
  assert.equal(topics["ok"].runs[run].outcome, "completed");
  assert.equal(topics["ok"].runs[run].active, "running");
  assert.equal(topics["runs"][run].outcome, "completed");
  assert.equal(topics["runs"][run].active, "running");

  harness.finish("a", child, 42);
  topics = check("once the child's done");
  assert.deepEqual(topics["queue"][waiter].dependencies, []);
  harness.finish("a", waiter);
  topics = check("once it's all done");
  assert.deepEqual(topics["queue"], {});
  assert.deepEqual(topics["modules"].test.workflows.ok.activeRuns, {});
  assert.equal(topics["ok"].runs[run].active, null);

  harness.post("register_manifests", {
    workspaceId: workspace,
    manifests: { test: { ok: { ...MANIFEST, delayMs: 5 }, other: MANIFEST } },
  });
  topics = check("after registering again");
  assert.equal(topics["ok"].configuration.delayMs, 5);
  assert.deepEqual(Object.keys(topics["modules"].test.workflows).sort(), ["ok", "other"]);

  harness.post("archive_module", { workspaceId: workspace, moduleName: "test" });
  topics = check("after archiving the module");
  assert.deepEqual(topics["modules"], {});
  assert.deepEqual(topics["manifests"], {});

  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.post("pause_workspace", { workspaceId: workspace });
  const token = harness.post("create_token", { name: "t1" });
  topics = check("with a workspace, a pause and a token");
  assert.equal(topics["workspaces"][workspace].state, "paused");
  assert.deepEqual(topics["workspaces"][derived], { name: "derived", baseId: workspace, state: "active" });
  assert.equal(Object.keys(topics["tokens"]).length, 1);

  harness.post("resume_workspace", { workspaceId: workspace });
  harness.post("revoke_token", { externalId: token.externalId });
  topics = check("after resuming and revoking");
  assert.equal(topics["workspaces"][workspace].state, "active");
});

test("a run is running once anything of it is assigned, and queued again when only waiting work is left", () => {
  const { harness, workspace } = setup();
  harness.post("register_manifests", { workspaceId: workspace, manifests: { test: { ok: MANIFEST } } });
  const check = watch(harness, workspace);
  harness.post("pause_workspace", { workspaceId: workspace });
  harness.worker("a", workspace);
  const { runId: run, executionId: root } = harness.submit(workspace);
  const active = (when: string) => {
    const topics = check(when);
    assert.equal(topics["ok"].runs[run].active, topics["modules"].test.workflows.ok.activeRuns[run] ?? null);
    return topics["ok"].runs[run].active;
  };
  assert.equal(active("while paused"), "queued");
  harness.post("resume_workspace", { workspaceId: workspace });
  assert.equal(active("once it's assigned"), "running");

  // Nothing can run this child, so it's left waiting once the root is done.
  harness.child("a", 1, root, "elsewhere", []);
  assert.equal(active("with a child waiting"), "running");
  harness.finish("a", root);
  assert.equal(active("with only the child left"), "queued");
});

test("a module's runs are shown once its manifest arrives, and archiving removes it", () => {
  const { harness, workspace } = setup();
  const path = `workspaces/${workspace}/modules`;
  const modules = harness.subscribe("t", 1, path);
  const { runId: run } = harness.submit(workspace);
  assert.deepEqual(modules(), {});
  harness.post("register_manifests", { workspaceId: workspace, manifests: { test: { ok: MANIFEST } } });
  assert.deepEqual(modules(), { test: { workflows: { ok: { activeRuns: { [run]: "queued" } } } } });
  harness.post("archive_module", { workspaceId: workspace, moduleName: "test" });
  assert.deepEqual(modules(), {});
  assert.deepEqual(harness.get(path), {});
});

test("archiving a module drops a workflow's definition but not its runs", () => {
  const { harness, workspace } = setup();
  harness.post("register_manifests", {
    workspaceId: workspace,
    manifests: { test: { ok: MANIFEST, unrun: MANIFEST } },
  });
  const path = `workspaces/${workspace}/workflows/test`;
  const ok = harness.subscribe("t", 1, `${path}/ok`);
  const unrun = harness.subscribe("t", 2, `${path}/unrun`);
  const { runId: run } = harness.submit(workspace);
  assert.deepEqual(ok().parameters, [{ name: "x", default: null, annotation: null }]);
  assert.equal(ok().instruction, "Run it");

  harness.post("archive_module", { workspaceId: workspace, moduleName: "test" });
  assert.deepEqual(ok(), harness.get(`${path}/ok`));
  assert.equal(ok().parameters, null);
  assert.equal(ok().instruction, null);
  assert.equal(ok().configuration, null);
  assert.deepEqual(Object.keys(ok().runs), [run]);
  // One that never ran is left with nothing, rather than what it was, though
  // looked for afresh it isn't there at all.
  assert.deepEqual(unrun(), { parameters: null, instruction: null, configuration: null, runs: {} });
  assert.deepEqual(harness.get(`${path}/unrun`), { error: "not_found" });
});

test("a workflow shows its fifty most recent runs", () => {
  const { harness, workspace } = setup();
  const runs: string[] = [];
  for (let i = 0; i < 51; i++) {
    harness.now += 1;
    runs.push(harness.submit(workspace).runId);
  }
  const path = `workspaces/${workspace}/workflows/test/ok`;
  const held = harness.subscribe("t", 1, path);
  assert.deepEqual(Object.keys(held().runs).sort(), runs.slice(1).sort());
  harness.now += 1;
  runs.push(harness.submit(workspace).runId);
  assert.deepEqual(held(), harness.get(path));
  assert.deepEqual(Object.keys(held().runs).sort(), runs.slice(2).sort());
});

test("a workspace shows its hundred most recent runs, whatever they're of", () => {
  const { harness, workspace } = setup();
  const path = `workspaces/${workspace}/runs`;
  const held = harness.subscribe("t", 1, path);
  assert.deepEqual(held(), {});
  const runs: string[] = [];
  for (let i = 0; i < 101; i++) {
    harness.now += 1;
    runs.push(harness.submit(workspace, i % 2 ? "odd" : "even").runId);
  }
  assert.deepEqual(held(), harness.get(path));
  assert.deepEqual(Object.keys(held()).sort(), runs.slice(1).sort());
  assert.equal(held()[runs[1]!].target, "odd");
  assert.equal(held()[runs[2]!].target, "even");
  assert.equal(held()[runs[2]!].active, "queued");
});

test("a run's outcome is that of the last attempt at its first step in its own workspace", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace);
  const listed = harness.subscribe("t", 1, `workspaces/${workspace}/runs`);
  const { runId: run, stepId, executionId: first } = harness.submit(workspace);
  // (Which isn't there to be subscribed to until it's run)
  const workflow = harness.subscribe("t", 2, `workspaces/${workspace}/workflows/test/ok`);
  const stands = () => {
    const { outcome, active } = listed()[run];
    assert.deepEqual({ outcome, active }, { outcome: workflow().runs[run].outcome, active: workflow().runs[run].active });
    return [outcome, active];
  };
  harness.message("a", "put_error", [first, ["Boom", "failed", []]]);
  harness.message("a", "notify_terminated", [[first]]);
  assert.deepEqual(stands(), ["errored", null]);

  // Another workspace's re-run is its own.
  harness.post("rerun_step", { workspaceId: derived, stepId });
  assert.deepEqual(stands(), ["errored", null]);

  const { executionId: second } = harness.post("rerun_step", { workspaceId: workspace, stepId });
  assert.deepEqual(stands(), [null, "running"]);
  harness.finish("a", second);
  assert.deepEqual(stands(), ["completed", null]);
});

// Asks a question from an execution, as a worker would, with a key or without.
function ask(harness: Harness, conn: string, id: number, from: string, key: string | null = null) {
  harness.call(conn, id, "submit_input", [from, "Name?", {}, null, key, "Name", null, null, null]);
  const input = harness.reply(conn, id)[2] as string;
  return { input, handle: { type: "input", id: input } };
}

test("a workspace lists its inputs: those being waited on, and how the rest have ended up", () => {
  const { harness, workspace } = setup();
  const path = `workspaces/${workspace}/inputs`;
  const held = harness.subscribe("t", 1, path);
  harness.worker("a", workspace);
  const { runId: run, executionId: root } = harness.submit(workspace);
  const stands = (input: string) => {
    assert.deepEqual(held(), harness.get(path));
    const { active, response } = held()[input];
    return [active, response?.type ?? null];
  };

  // Asked, and not waited on yet.
  const first = ask(harness, "a", 1, root);
  assert.deepEqual(held()[first.input], {
    runId: run,
    createdAt: harness.now,
    title: "Name",
    requires: {},
    active: false,
    response: null,
  });
  harness.call("a", 2, "select", [[first.handle], root, null, true, false]);
  assert.deepEqual(stands(first.input), [true, null]);

  harness.now += 5;
  harness.post("respond_input", { inputId: first.input, value: "Alice" });
  assert.deepEqual(stands(first.input), [false, "value"]);
  // Without the answer itself, which the input's own topic has.
  assert.deepEqual(Object.keys(held()[first.input].response).sort(), ["createdAt", "createdBy", "type"]);
  assert.equal(held()[first.input].response.createdAt, harness.now);

  // What was waiting ends without an answer, and the input is left as it was.
  const second = ask(harness, "a", 3, root);
  harness.call("a", 4, "select", [[second.handle], root, null, true, false]);
  assert.deepEqual(stands(second.input), [true, null]);
  harness.finish("a", root);
  assert.deepEqual(stands(second.input), [false, null]);
  assert.deepEqual(stands(first.input), [false, "value"]);
});

test("besides those being waited on, a workspace lists its fifty most recent inputs, by when they were answered or else asked", () => {
  const { harness, workspace } = setup();
  const path = `workspaces/${workspace}/inputs`;
  harness.worker("a", workspace);
  const root = harness.submit(workspace).executionId as string;
  const inputs: string[] = [];
  for (let i = 0; i < 52; i++) {
    harness.now += 1;
    inputs.push(ask(harness, "a", i + 1, root).input);
  }
  const held = harness.subscribe("t", 1, path);
  const listed = () => {
    assert.deepEqual(held(), harness.get(path));
    return Object.keys(held()).sort();
  };
  assert.deepEqual(listed(), inputs.slice(2).sort());

  // The oldest is the most recent once it's answered, and one that's waited
  // on is listed whatever else is.
  harness.now += 1;
  harness.post("dismiss_input", { inputId: inputs[0] });
  harness.call("a", 100, "select", [[{ type: "input", id: inputs[1] }], root, null, true, false]);
  assert.deepEqual(listed(), [inputs[0]!, inputs[1]!, ...inputs.slice(3)].sort());
  assert.equal(held()[inputs[1]!].active, true);
});

test("an answer is inherited from a workspace's base, and a question that's still open there isn't", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.worker("a", workspace);
  harness.worker("b", derived);
  const { stepId, executionId: root } = harness.submit(workspace);
  const answered = ask(harness, "a", 1, root, "answered");
  const open = ask(harness, "a", 2, root, "open");
  harness.post("respond_input", { inputId: answered.input, value: "Alice" });

  const { executionId: rerun } = harness.post("rerun_step", { workspaceId: derived, stepId });
  assert.equal(ask(harness, "b", 1, rerun, "answered").input, answered.input);
  const own = ask(harness, "b", 2, rerun, "open");
  assert.notEqual(own.input, open.input);
  // Which is then the one that's found there, and the base's in the base.
  assert.equal(ask(harness, "b", 3, rerun, "open").input, own.input);
  assert.equal(ask(harness, "a", 3, root, "open").input, open.input);

  const listed = (id: string) => Object.keys(harness.get(`workspaces/${id}/inputs`)).sort();
  assert.deepEqual(listed(workspace), [answered.input, open.input].sort());
  assert.deepEqual(listed(derived), [own.input]);
});

test("a workspace's runs are those started in it, not in one it inherits from", () => {
  const { harness, workspace } = setup();
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  const base = harness.subscribe("t", 1, `workspaces/${workspace}/runs`);
  const own = harness.subscribe("t", 2, `workspaces/${derived}/runs`);
  const { runId: run } = harness.submit(workspace);
  assert.deepEqual(Object.keys(base()), [run]);
  assert.deepEqual(own(), {});
  assert.deepEqual(harness.get("workspaces/nowhere/runs"), { error: "not_found" });
});
