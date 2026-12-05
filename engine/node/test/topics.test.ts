// What topics send: values kept up to date by the smallest updates that get there,
// and the workspace-level topics' values.

import assert from "node:assert/strict";
import { test } from "node:test";
import { type Json, type TopicSource, Topics } from "../../core/src/topics.ts";
import { Harness, inputHandle, json, raw, setup } from "./harness.ts";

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

test("a topic that can't be built is refused to whoever subscribes, and isn't held for anyone", (t) => {
  const errors = t.mock.method(console, "error", () => {});
  let broken = true;
  let missing = false;
  const frames: any[] = [];
  const topics = new Topics(
    () => ({
      root: [],
      full: () => {
        if (broken) throw new Error("no");
        return missing ? undefined : { ok: true };
      },
    }),
    (effect) => {
      if (effect.type === "send") frames.push(JSON.parse(effect.frame));
    },
    () => 0,
    () => false,
  );
  topics.message("c", JSON.stringify([2, 1, "x"]));
  assert.deepEqual(frames, [[0, 1, "error"]]);
  assert.equal(errors.mock.callCount(), 1);
  topics.touch("x");
  topics.flush();
  assert.equal(frames.length, 1, "nothing more for it");
  // Built afresh for the next subscriber, once it can be.
  broken = false;
  topics.message("c", JSON.stringify([2, 2, "x"]));
  assert.deepEqual(frames.at(-1), [2, 2, { ok: true }]);

  // One that isn't there is refused as such.
  topics.message("c", JSON.stringify([3, 2]));
  missing = true;
  topics.message("c", JSON.stringify([2, 3, "x"]));
  assert.deepEqual(frames.at(-1), [0, 3, "not_found"]);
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

test("a workspace's executions topic counts what's assigned in it, by the hour, as it happens", () => {
  const { harness, workspace } = setup();
  const HOUR = 60 * 60 * 1000;
  const hour = (at: number) => String(Math.floor(at / HOUR));
  const start = harness.now;
  const counts = harness.subscribe("t", 1, `workspaces/${workspace}/executions`);
  assert.deepEqual(counts(), {});

  // Nothing's counted until a worker's given it.
  const root = harness.submit(workspace).executionId as string;
  assert.deepEqual(counts(), {});
  harness.worker("a", workspace, ["ok", "child"]);
  harness.message("a", "declare_targets", [{ test: { workflow: ["ok", "child"] } }, 0]);
  assert.deepEqual(counts(), { [hour(start)]: 1 });
  harness.finish("a", harness.child("a", 1, root, "child", []));
  assert.deepEqual(counts(), { [hour(start)]: 2 });

  // The next hour's are counted on their own.
  harness.now = start + HOUR;
  harness.finish("a", harness.child("a", 2, root, "child", []));
  assert.deepEqual(counts(), { [hour(start)]: 2, [hour(start + HOUR)]: 1 });

  // As is another workspace's, which isn't this one's.
  const { id: derived } = harness.post("create_workspace", { name: "derived", baseId: workspace });
  const derivedCounts = harness.subscribe("t", 2, `workspaces/${derived}/executions`);
  harness.worker("b", derived, ["ok", "child"]);
  const [run, step] = root.split(":");
  harness.post("rerun_step", { workspaceId: derived, stepId: `${run}:${step}` });
  assert.deepEqual(derivedCounts(), { [hour(start + HOUR)]: 1 });
  assert.deepEqual(counts(), { [hour(start)]: 2, [hour(start + HOUR)]: 1 });

  // Built afresh, it's the same, and only goes back 31 days.
  assert.deepEqual(harness.get(`workspaces/${workspace}/executions`), counts());
  harness.now = start + 31 * 24 * HOUR;
  assert.deepEqual(harness.get(`workspaces/${workspace}/executions`), { [hour(start + HOUR)]: 1 });
  assert.deepEqual(harness.get("workspaces/nowhere/executions"), { error: "not_found" });
});

test("a session's entry shows its worker's targets by module, its tags, and how much it takes at once", () => {
  const sessions = () => {
    const { harness, workspace } = setup({}, { seed: 1 });
    const targets = { app: { workflow: ["main"], task: ["helper"] } };
    const sessionId = harness.worker("a", workspace, targets, {
      concurrency: 3,
      provides: { gpu: ["a100"] },
      accepts: { pool: "x" },
    });
    return { id: sessionId.split(".")[0]!, topic: harness.get(`workspaces/${workspace}/sessions`) };
  };
  const { id, topic } = sessions();
  assert.deepEqual(topic, {
    [id]: {
      connected: true,
      activated: true,
      executing: 0,
      concurrency: 3,
      poolName: null,
      targets: { app: ["helper", "main"] },
      provides: { gpu: ["a100"] },
      accepts: { pool: ["x"] },
      workerState: null,
      executions: 0,
      createdBy: null,
    },
  });
  // With ids from a seed, the whole topic is the same every time.
  assert.deepEqual(sessions().topic, topic);
});

// A registered workflow with every option of its configuration set.
const CONFIGURED = {
  parameters: [{ name: "x", default: "1", annotation: "int" }],
  waitFor: [0],
  cache: { params: true, max_age_ms: 60000, namespace: "n", version: "v1" },
  defer: { params: true },
  delayMs: 5,
  retries: { limit: 2, backoff_min_ms: 10, backoff_max_ms: 20 },
  recurrent: true,
  timeoutMs: 1000,
  requires: { gpu: ["a100"] },
  memo: true,
  streams: { buffer: 2, timeout_ms: 500 },
  concurrency: { limit: 1 },
  instruction: "Run it",
};

// A workspace with a bit of everything, so that every field of every topic
// Studio reads is filled in somewhere: workspaces derived and archived,
// manifests, pools (one launching a worker for what no other can run, one
// disabled), a worker with tags, a running run with children waiting on a slot,
// a result, a time, a tag and a concurrency limit, a failed run, inputs open and
// answered, a closed stream, a catalog path published twice, an asset, a token
// and a secret. Each topic is
// subscribed to as soon as there's something to see, and read as it's been kept
// up to date, checked against what it would be built as afresh. Ids are from a
// seed.
function everything() {
  const { harness, workspace } = setup({ secret: "engine-secret", launcherTypes: ["process"] }, { seed: 1 });
  const paths: Record<string, string> = {};
  const held: Record<string, () => any> = {};
  const watch = (name: string, path: string) => {
    paths[name] = path;
    held[name] = harness.subscribe("t", Object.keys(held).length, path);
  };
  const ws = `workspaces/${workspace}`;
  for (const name of ["manifests", "modules", "runs", "queue", "sessions", "pools", "inputs", "catalog", "executions"]) {
    watch(name, `${ws}/${name}`);
  }
  watch("workspaces", "workspaces");
  watch("tokens", "tokens");
  watch("secrets", "secrets");

  harness.post("register_manifests", {
    workspaceId: workspace,
    manifests: { test: { main: CONFIGURED, plain: { parameters: [], waitFor: [], delayMs: 0 } } },
  });
  watch("workflow", `${ws}/workflows/test/main`);
  const { id: old } = harness.post("create_workspace", { name: "old" });
  harness.post("create_workspace", { name: "derived", baseId: workspace });
  harness.post("archive_workspace", { workspaceId: old });
  const launcher = { type: "process", directory: "/tmp" };
  harness.post("create_pool", { workspaceId: workspace, poolName: "p", pool: { modules: ["test"], provides: { gpu: ["h100"] }, launcher } });
  harness.post("create_pool", { workspaceId: workspace, poolName: "q", pool: { modules: ["other"], launcher } });
  harness.post("disable_pool", { workspaceId: workspace, poolName: "q" });
  watch("pool", `${ws}/pools/p`);

  harness.worker("a", workspace, { test: { workflow: ["main", "plain"], task: ["child"] } }, {
    concurrency: 3,
    provides: { gpu: ["a100"] },
  });
  const failed = harness.submit(workspace, "plain").executionId as string;
  harness.fail("a", failed);
  harness.now += 1;
  const root = harness.submit(workspace, "main", { arguments: [json(1)] }).executionId as string;
  harness.now += 1;
  const first = harness.child("a", root, "child", [raw(1)]);
  harness.child("a", root, "child", [["raw", null, [["execution", first]]]], { waitFor: [0] });
  harness.child("a", root, "child", [raw(3)], { delayMs: 500 });
  harness.child("a", root, "child", [raw(4)], { requires: { gpu: ["h100"] } });
  const limit = { limit: 1, key: null };
  harness.child("a", root, "child", [raw(5)], { concurrency: limit });
  harness.child("a", root, "child", [raw(5)], { concurrency: limit });

  harness.now += 1;
  const open = harness.input("a", root, { title: "Name" });
  watch("open", `inputs/${open}`);
  harness.select("a", root, [inputHandle(open)]);
  const answered = harness.input("a", root, { title: "Other", key: "k" });
  watch("answered", `inputs/${answered}`);
  harness.post("respond_input", { inputId: answered, value: "Alice" });

  harness.now += 1;
  const stream = harness.registerStream("a", root, 0, { buffer: 2, timeoutMs: 500 }).id;
  watch("stream", `streams/${stream}`);
  harness.message("a", "stream_append", [root, 0, 0, raw("x")]);
  harness.now += 1;
  harness.message("a", "stream_append", [root, 0, 1, raw("y")]);
  harness.message("a", "stream_close", [root, 0, null]);

  harness.post("publish_catalog", { workspaceId: workspace, path: "a/b", argument: json({ x: 1 }) });
  harness.now += 1;
  harness.post("publish_catalog", { workspaceId: workspace, path: "a/b", argument: json({ x: 2 }) });
  harness.post("create_token", { name: "reader", workspaces: ["default"] });
  harness.post("set_secrets", { workspaces: ["default"], values: { "api-key": "hidden" } });
  const { assetId } = harness.post("create_asset", {
    workspaceId: workspace,
    name: "data",
    entries: [
      { path: "d/a.csv", blobKey: "a".repeat(64), size: 3, metadata: { rows: 1 } },
      { path: "b.txt", blobKey: "b".repeat(64), size: 4 },
    ],
  });
  watch("asset", `asset/${assetId}`);

  return (name: string) => {
    const value = held[name]!();
    assert.deepEqual(value, harness.get(paths[name]!), name);
    return value;
  };
}

test("the workspaces topic lists every workspace, archived ones too, with its base and state", () => {
  const read = everything();
  assert.deepEqual(read("workspaces"), {
    W3cS: { name: "default", baseId: null, state: "active" },
    Wf38: { name: "old", baseId: null, state: "archived" },
    WY2q: { name: "derived", baseId: "W3cS", state: "active" },
  });
});

test("a workspace's manifests show each registered workflow's definition with its defaults filled in, and its modules which of its runs are active", () => {
  const read = everything();
  assert.deepEqual(read("manifests"), {
    test: {
      main: {
        parameters: [{ name: "x", default: "1", annotation: "int" }],
        waitFor: [0],
        cache: { params: true, maxAgeMs: 60000, namespace: "n", version: "v1" },
        defer: { params: true },
        delayMs: 5,
        retries: { limit: 2, backoffMinMs: 10, backoffMaxMs: 20 },
        requires: { gpu: ["a100"] },
        concurrency: { limit: 1, params: false, namespace: null },
      },
      plain: {
        parameters: [],
        waitFor: [],
        cache: null,
        defer: null,
        delayMs: 0,
        retries: null,
        requires: {},
        concurrency: null,
      },
    },
  });
  assert.deepEqual(read("modules"), { test: { workflows: { main: { activeRuns: { Rk5j: "running" } }, plain: { activeRuns: {} } } } });
});

test("a workflow's topic shows its parameters, instruction, every option of its configuration, and its runs", () => {
  const read = everything();
  assert.deepEqual(read("workflow"), {
    parameters: [{ name: "x", default: "1", annotation: "int" }],
    instruction: "Run it",
    configuration: {
      waitFor: [0],
      cache: { params: true, maxAgeMs: 60000, namespace: "n", version: "v1" },
      defer: { params: true },
      delayMs: 5,
      retries: { limit: 2, backoffMinMs: 10, backoffMaxMs: 20 },
      recurrent: true,
      timeoutMs: 1000,
      requires: { gpu: ["a100"] },
      memo: true,
      streams: { buffer: 2, timeoutMs: 500 },
      concurrency: { limit: 1, params: false, namespace: null },
    },
    runs: {
      Rk5j: { id: "Rk5j", createdAt: 1000001, createdBy: null, outcome: null, active: "running" },
    },
  });
});

test("a workspace's runs show how each began, how it ended and whether it's still active, and its executions what's been assigned by the hour", () => {
  const read = everything();
  assert.deepEqual(read("runs"), {
    RBLD: {
      id: "RBLD",
      createdAt: 1000000,
      createdBy: null,
      outcome: "errored",
      active: null,
      module: "test",
      target: "plain",
    },
    Rk5j: {
      id: "Rk5j",
      createdAt: 1000001,
      createdBy: null,
      outcome: null,
      active: "running",
      module: "test",
      target: "main",
    },
  });
  assert.deepEqual(read("executions"), { "0": 4 });
});

test("a queue entry says what it is, when it was made, assigned or is due, what holds it back and what it requires", () => {
  const read = everything();
  assert.deepEqual(read("queue"), {
    "Rk5j:1:1": {
      module: "test",
      target: "main",
      runId: "Rk5j",
      stepId: "Rk5j:1",
      stepNumber: 1,
      attempt: 1,
      executeAfter: null,
      createdAt: 1000001,
      assignedAt: 1000001,
      dependencies: [],
      requires: {},
    },
    "Rk5j:2:1": {
      module: "test",
      target: "child",
      runId: "Rk5j",
      stepId: "Rk5j:2",
      stepNumber: 2,
      attempt: 1,
      executeAfter: null,
      createdAt: 1000002,
      assignedAt: 1000002,
      dependencies: [],
      requires: {},
    },
    "Rk5j:3:1": {
      module: "test",
      target: "child",
      runId: "Rk5j",
      stepId: "Rk5j:3",
      stepNumber: 3,
      attempt: 1,
      executeAfter: null,
      createdAt: 1000002,
      assignedAt: null,
      dependencies: [{ type: "execution", executionId: "Rk5j:2:1" }],
      requires: {},
    },
    "Rk5j:4:1": {
      module: "test",
      target: "child",
      runId: "Rk5j",
      stepId: "Rk5j:4",
      stepNumber: 4,
      attempt: 1,
      executeAfter: 1000502,
      createdAt: 1000002,
      assignedAt: null,
      dependencies: [],
      requires: {},
    },
    "Rk5j:5:1": {
      module: "test",
      target: "child",
      runId: "Rk5j",
      stepId: "Rk5j:5",
      stepNumber: 5,
      attempt: 1,
      executeAfter: null,
      createdAt: 1000002,
      assignedAt: null,
      // Ready, and waiting for the worker its pool has launched for it.
      dependencies: [{ type: "workers", reason: "starting", pools: ["p"] }],
      requires: { gpu: ["h100"] },
    },
    "Rk5j:6:1": {
      module: "test",
      target: "child",
      runId: "Rk5j",
      stepId: "Rk5j:6",
      stepNumber: 6,
      attempt: 1,
      executeAfter: null,
      createdAt: 1000002,
      assignedAt: 1000002,
      dependencies: [],
      requires: {},
    },
    "Rk5j:7:1": {
      module: "test",
      target: "child",
      runId: "Rk5j",
      stepId: "Rk5j:7",
      stepNumber: 7,
      attempt: 1,
      executeAfter: null,
      createdAt: 1000002,
      assignedAt: null,
      dependencies: [{ type: "concurrency", key: "eedf7e15d6", limit: 1, holders: ["Rk5j:6:1"] }],
      requires: {},
    },
  });
});

test("a workspace's sessions show each worker's connection, whether it has ever connected, load, targets and tags, and a launched one's pool and state", () => {
  const read = everything();
  assert.deepEqual(read("sessions"), {
    rn6XRFKdCLqp: {
      connected: true,
      activated: true,
      executing: 3,
      concurrency: 3,
      poolName: null,
      targets: { test: ["child", "main", "plain"] },
      provides: { gpu: ["a100"] },
      accepts: {},
      workerState: null,
      executions: 4,
      createdBy: null,
    },
    // Launched, and not yet connected.
    nfCffmqY5yyV: {
      connected: false,
      activated: false,
      executing: 0,
      concurrency: 0,
      poolName: "p",
      targets: {},
      provides: { gpu: ["h100"] },
      accepts: {},
      workerState: "active",
      executions: 0,
      createdBy: null,
    },
  });
});

test("the pools topics show each pool's configuration and state, and a pool's workers as they're launched", () => {
  const read = everything();
  assert.deepEqual(read("pools"), {
    p: {
      modules: ["test"],
      provides: { gpu: ["h100"] },
      accepts: {},
      launcher: { directory: "/tmp", type: "process" },
      state: "active",
      version: 1,
    },
    q: {
      modules: ["other"],
      provides: {},
      accepts: {},
      launcher: { directory: "/tmp", type: "process" },
      state: "disabled",
      // (Being disabled isn't a version.)
      version: 1,
    },
  });
  assert.deepEqual(read("pool"), {
    pool: {
      modules: ["test"],
      provides: { gpu: ["h100"] },
      accepts: {},
      launcher: { directory: "/tmp", type: "process" },
      state: "active",
      version: 1,
    },
    workers: {
      "ffe79923-c476-450c-bffc-9a43716341ba": {
        startingAt: 1000002,
        startedAt: null,
        startError: null,
        stoppingAt: null,
        stoppedAt: null,
        stopError: null,
        deactivatedAt: null,
        error: null,
        logs: null,
        state: "active",
        sessionId: "nfCffmqY5yyV",
        connected: false,
        executions: 0,
        detail: null,
        poolVersion: 1,
      },
    },
  });
});

test("a workspace lists its inputs without their answers, and an input's own topic has the question and the answer", () => {
  const read = everything();
  assert.deepEqual(read("inputs"), {
    "Rk5j/i1": {
      runId: "Rk5j",
      createdAt: 1000003,
      title: "Name",
      requires: {},
      active: true,
      response: null,
    },
    "Rk5j/i2": {
      runId: "Rk5j",
      createdAt: 1000003,
      title: "Other",
      requires: {},
      active: false,
      response: { type: "value", createdAt: 1000003, createdBy: null },
    },
  });
  assert.deepEqual(read("open"), {
    key: null,
    template: "Name?",
    placeholders: {},
    schema: null,
    initial: null,
    title: "Name",
    actions: null,
    requires: {},
    createdAt: 1000003,
    response: null,
    active: true,
  });
  assert.deepEqual(read("answered"), {
    key: "k",
    template: "Name?",
    placeholders: {},
    schema: null,
    initial: null,
    title: "Other",
    actions: null,
    requires: {},
    createdAt: 1000003,
    response: { type: "value", createdAt: 1000003, value: "Alice" },
    active: false,
  });
});

test("the catalog topic shows each path's latest version", () => {
  const read = everything();
  assert.deepEqual(read("catalog"), {
    "a/b": {
      path: "a/b",
      number: 2,
      sequence: 2,
      value: { type: "raw", data: { type: "dict", items: ["x", 2] }, references: [] },
      createdAt: 1000006,
      workspaceId: "W3cS",
      publishedBy: null,
      createdBy: null,
    },
  });
});

test("a stream's topic shows where it's from, how it's configured, its items and how it closed", () => {
  const read = everything();
  assert.deepEqual(read("stream"), {
    id: "Rk5j:1_0",
    step: { stepId: "Rk5j:1", module: "test", target: "main" },
    workspaceId: "W3cS",
    index: 0,
    position: 0,
    buffer: 2,
    timeoutMs: 500,
    openedAt: 1000004,
    attempts: [1],
    closure: { reason: "complete", error: null, attempt: 1, closedAt: 1000005 },
    items: [
      {
        sequence: 0,
        value: { type: "raw", data: "x", references: [] },
        attempt: 1,
        createdAt: 1000004,
      },
      {
        sequence: 1,
        value: { type: "raw", data: "y", references: [] },
        attempt: 1,
        createdAt: 1000005,
      },
    ],
    totalCount: 2,
    tailSize: 200,
  });
});

test("an asset's topic lists its entries by path", () => {
  const read = everything();
  assert.deepEqual(read("asset"), {
    name: "data",
    entries: {
      "d/a.csv": {
        blobKey: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        size: 3,
        metadata: { rows: 1 },
      },
      "b.txt": {
        blobKey: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        size: 4,
        metadata: {},
      },
    },
  });
});

test("the tokens and secrets topics show what each is for and who can use it, never the token or the value", () => {
  const read = everything();
  assert.deepEqual(read("tokens"), {
    JzF2DQqKSm4W: {
      id: 1,
      externalId: "JzF2DQqKSm4W",
      name: "reader",
      workspaces: ["default"],
      createdAt: 1000,
      expiresAt: null,
      createdBy: null,
    },
  });
  assert.deepEqual(read("secrets"), {
    "api-key@default": {
      workspaces: "default",
      name: "api-key",
      version: 1,
      createdAt: 1000,
      updatedAt: 1000,
      updatedBy: null,
    },
  });
});
