// Pools: how they're configured, which launch for an execution's module, and
// what becomes of the workers they launch.

import assert from "node:assert/strict";
import { test } from "node:test";
import { migrate, migrations, storedDefinition } from "@coflux/core";
import { NodeSql } from "../src/sql.ts";
import { Harness, setup } from "./harness.ts";
import { calls, connectLaunched, fleet, poolWorkers, sentTo } from "./scenarios.ts";

const PROCESS = { type: "process", directory: "/tmp" };

// An engine with a workspace, the launcher types given and a secret to keep
// secrets with, and requests about its pools, each giving status and body.
function pools(launcherTypes = ["process"]) {
  const { harness, workspace } = setup({ launcherTypes, secret: "engine-secret" });
  const request = (name: string, body: Record<string, unknown> = {}, headers: Record<string, string> = {}) =>
    harness.request(name, { workspaceId: workspace, ...body }, headers);
  const create = (poolName: string, pool: Record<string, unknown>) =>
    request("create_pool", { poolName, pool });
  const update = (poolName: string, pool: unknown) => request("update_pool", { poolName, pool });
  const read = (poolName: string) => harness.get(`workspaces/${workspace}/pools/${poolName}`).pool;
  return { harness, workspace, request, create, update, read };
}

// A launched worker that has connected, and not yet said what it can run.
function connectSilently(harness: Harness, conn: string, workspace: string, launch: any): void {
  const token = Buffer.from(launch.env.COFLUX_SESSION).toString("base64url");
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/worker",
    query: { workspaceId: workspace },
    headers: { "sec-websocket-protocol": `session.${token}, v1` },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set(conn, upgrade.attachment);
  harness.engine.opened(conn, upgrade.attachment);
}

// Lands each launch, and connects its worker as `w0`, `w1`, ... in turn.
function landAll(harness: Harness, workspace: string, launches: any[], o: { concurrency?: number } = {}) {
  launches.forEach((launch, i) => {
    harness.engine.launched(launch.worker, { ok: true, data: { n: i } });
    connectLaunched(harness, `w${i}`, workspace, launch, o);
  });
}

// The arguments a pool with these modules launches its worker with, for work
// in a module, or null if it doesn't launch for it.
function launchFor(modules: string[], module: string): string[] | null {
  const harness = new Harness(false, { launcherTypes: ["process"] });
  const { id: workspaceId } = harness.post("create_workspace", { name: "default" });
  const created = harness.post("create_pool", {
    workspaceId,
    poolName: "p",
    pool: { modules, launcher: { type: "process", directory: "/tmp" } },
  });
  assert.equal(created, null);
  harness.post("submit_workflow", { workspaceId, module, target: "t", arguments: [] });
  const launches = harness.launcherCalls.filter((c) => c.type === "launch");
  return launches.length > 0 ? (launches[0] as any).args : null;
}

test("a pool's module covers itself and its submodules, by whole components", () => {
  assert.deepEqual(launchFor(["myapp"], "myapp"), ["myapp"]);
  assert.deepEqual(launchFor(["myapp"], "myapp.workflows"), ["myapp"]);
  assert.deepEqual(launchFor(["myapp"], "myapp.jobs.nightly"), ["myapp"]);
  assert.equal(launchFor(["myapp"], "myapp2"), null);
  assert.equal(launchFor(["myapp.work"], "myapp.workflows"), null);
  assert.equal(launchFor(["myapp.workflows"], "myapp"), null);
});

test("any of a pool's modules will do, and its workers are started with all of them", () => {
  assert.deepEqual(launchFor(["other", "myapp.tasks"], "myapp.tasks.io"), ["other", "myapp.tasks"]);
  assert.equal(launchFor(["other", "myapp.tasks"], "myapp.workflows"), null);
});

test("a pool with no modules hosts everything, and tells its workers so", () => {
  assert.deepEqual(launchFor([], "anything.at.all"), ["--all-modules"]);
});

test("a pool launches for waiting work, which its worker takes once the launch has landed, across losing memory", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  assert.deepEqual(launch.args, ["test"]);
  assert.equal(launch.env.COFLUX_WORKSPACE, "default");
  assert.equal(launch.launcher.directory, "/tmp");
  harness.restart();
  harness.submit(workspace);
  assert.equal(calls(harness, "launch").length, 0, "one at a time, even after losing memory");
  connectLaunched(harness, "w", workspace, launch);
  assert.deepEqual(harness.executes("w"), [], "not before its launch has landed");
  harness.restart();
  assert.equal(harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } }), true);
  assert.deepEqual(harness.executes("w"), [executionId]);
  const [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.startedAt);
  assert.equal(worker.connected, true);
  assert.equal(worker.executions, 1);
});

test("an execution says where it ran: its session, and the pool's worker that was for, once both have gone too", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [run, step] = executionId.split(":");
  const where = () =>
    harness.get(`workspaces/${workspace}/runs/${run}`).steps[`${run}:${step}`].executions["1"].session;
  assert.equal(where(), null, "nowhere, until it's given to a worker");
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  connectLaunched(harness, "w", workspace, launch);
  const ran = {
    id: launch.env.COFLUX_SESSION.split(".")[0],
    // The engine opened it, for the pool.
    createdBy: null,
    poolName: "p",
    workerId: launch.worker,
  };
  assert.deepEqual(where(), ran);

  harness.finish("w", executionId);
  harness.engine.polled(launch.worker, { status: "exited", error: null, logs: null });
  const [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.deactivatedAt);
  assert.equal(Object.keys(harness.get(`workspaces/${workspace}/sessions`)).length, 0);
  harness.restart();
  assert.deepEqual(where(), ran);
});

test("a pool's engine host is what its workers connect to, and is accepted by its old name", () => {
  const { harness, workspace } = fleet({
    launcher: { type: "process", directory: "/tmp", serverHost: "old:7777", serverSecure: true },
  });
  const { launcher } = harness.get(`workspaces/${workspace}/pools/p`).pool;
  assert.equal(launcher.engineHost, "old:7777");
  assert.equal(launcher.engineSecure, true);
  assert.ok(!("serverHost" in launcher) && !("serverSecure" in launcher));
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  assert.equal(launch.env.COFLUX_HOST, "old:7777");
  assert.equal(launch.env.COFLUX_SECURE, "true");

  // In a patch, the new name wins over the old, and the old one can unset.
  const update = (launcherPatch: unknown) =>
    harness.post("update_pool", {
      workspaceId: workspace,
      poolName: "p",
      pool: { launcher: launcherPatch },
    });
  update({ engineHost: "new:7777", serverHost: "ignored:7777" });
  update({ serverSecure: null });
  const patched = harness.get(`workspaces/${workspace}/pools/p`).pool.launcher;
  assert.equal(patched.engineHost, "new:7777");
  assert.ok(!("engineSecure" in patched) && !("serverHost" in patched));
});

test("a pool stored with the old engine host names reads with the new ones", () => {
  const { harness, workspace } = fleet();
  harness.sql.run(
    "UPDATE pool_versions SET definition = ?",
    JSON.stringify({
      modules: ["test"],
      launcher: { type: "process", directory: "/tmp", serverHost: "stored:7777", serverSecure: false },
    }),
  );
  harness.restart();
  const expected = {
    type: "process",
    directory: "/tmp",
    engineHost: "stored:7777",
    engineSecure: false,
  };
  assert.deepEqual(harness.get(`workspaces/${workspace}/pools/p`).pool.launcher, expected);
  assert.deepEqual(harness.post("get_pools", { workspaceId: workspace }).p.launcher, expected);
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  assert.equal(launch.env.COFLUX_HOST, "stored:7777");
  assert.equal(launch.env.COFLUX_SECURE, "false");
});

test("an idle worker is asked to leave, then stopped through its launcher, with memory lost before every wake", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  connectLaunched(harness, "w", workspace, launch);
  // Its idle timeout runs from when it finished, not from when it was ready.
  harness.now += 10_000;
  harness.finish("w", executionId);
  harness.restart();
  harness.advance(4_999, { hibernating: true });
  assert.equal(sentTo(harness, "w", "stop").length, 0, "not idle for long enough");
  harness.advance(1, { hibernating: true });
  assert.equal(sentTo(harness, "w", "stop").length, 1, "asked over its connection");
  assert.equal(poolWorkers(harness, workspace)[0].state, "draining");
  const askedAt = harness.now;
  harness.advance(29_999, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 0, "given its grace");
  harness.advance(1, { hibernating: true });
  const [stop] = calls(harness, "stop");
  assert.deepEqual(stop.data, { pid: 1 });
  harness.engine.stopped(launch.worker, { ok: true });
  const stopping = poolWorkers(harness, workspace)[0];
  assert.equal(stopping.stoppingAt, askedAt, "stopping since it was first asked");
  assert.equal(stopping.deactivatedAt, null);
  assert.equal(stopping.stopError, null);
  harness.advance(60_000, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 0, "a stop that's been accepted isn't asked again");
  assert.equal(poolWorkers(harness, workspace)[0].stoppedAt, null, "asked isn't stopped");
  calls(harness, "poll");
  harness.restart();
  harness.disconnect("w");
  // Losing memory lost when it was last polled, so it's polled straight away.
  assert.equal(calls(harness, "poll").length, 1);
  harness.engine.polled(launch.worker, { status: "running" });
  harness.advance(5_000, { hibernating: true });
  assert.equal(calls(harness, "poll").length, 1, "a disconnected worker is polled every 5s");
  harness.engine.polled(launch.worker, { status: "exited", error: null, logs: null });
  const [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.deactivatedAt);
  assert.equal(worker.stoppedAt, worker.deactivatedAt);
  assert.equal(worker.error, null);
  assert.equal(worker.stopError, null);
  assert.equal(sentTo(harness, "w", "stop").length, 1, "asked once");
  assert.equal(harness.wakeAt, null, "nothing left to watch");
});

test("a removed pool's topic goes on, with the pool null and its workers followed", () => {
  const { harness, workspace } = fleet();
  const path = `workspaces/${workspace}/pools/p`;
  assert.deepEqual(harness.get(`workspaces/${workspace}/pools/never`), { pool: null, workers: {} });
  const pool = harness.subscribe("t", 1, path);
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  connectLaunched(harness, "w", workspace, launch);
  harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool: null });
  assert.equal(pool().pool, null);
  harness.disconnect("w");
  const [worker] = Object.values(pool().workers) as any[];
  assert.equal(worker.connected, false);
  assert.deepEqual(pool(), harness.get(path));
});

test("a launch whose result never comes is given up on, and its work launched for again", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  calls(harness, "launch");
  harness.advance(599_999, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 0);
  harness.advance(1, { hibernating: true });
  const [replacement, worker] = poolWorkers(harness, workspace);
  assert.equal(worker.error, "launch_incomplete");
  assert.equal(replacement.deactivatedAt, null);
  assert.equal(calls(harness, "launch").length, 1, "launched again");
});

test("a demand pool launches for each waiting execution up to its maximum, and failures together back it off once", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand", maxWorkers: 2 });
  for (let i = 0; i < 3; i++) harness.submit(workspace);
  const launches = calls(harness, "launch");
  assert.equal(launches.length, 2);
  for (const launch of launches) {
    harness.engine.launched(launch.worker, { ok: false, error: "launch_server_error", detail: "Try again" });
  }
  assert.equal(calls(harness, "launch").length, 0, "backing off");
  harness.advance(4_999, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 0);
  harness.advance(1, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 2, "one backoff of 5s, where two would be 10s");
  const failed = poolWorkers(harness, workspace).filter((w) => w.startError === "launch_server_error");
  assert.deepEqual(failed.map((w) => w.logs), ["Try again", "Try again"]);
});

test("a throttled pool is held back briefly, rather than backing off", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  for (let i = 0; i < 2; i++) {
    const [launch] = calls(harness, "launch");
    harness.engine.launched(launch.worker, { ok: false, error: "launch_throttled" });
    harness.advance(4_999, { hibernating: true });
    assert.equal(calls(harness, "launch").length, 0, "held");
    harness.advance(1, { hibernating: true });
    harness.launcherCalls = harness.launcherCalls.filter((c) => c.type === "launch");
  }
  assert.equal(calls(harness, "launch").length, 1, "the second hold is as short as the first");
});

test("a worker takes no more than its pool allows, though memory is lost in between, then leaves", () => {
  const { harness, workspace } = fleet({ maxExecutions: 2, idleTimeoutMs: 60_000 });
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  harness.finish("w", first);
  harness.restart();
  const second = harness.submit(workspace).executionId as string;
  assert.deepEqual(harness.executes("w"), [first, second]);
  harness.restart();
  harness.submit(workspace);
  assert.deepEqual(harness.executes("w"), [first, second], "spent");
  harness.finish("w", second);
  assert.equal(sentTo(harness, "w", "stop").length, 1, "let go once done, whatever its idle timeout");
});

test("each change to a worker's state is kept, with why it was made", () => {
  const { harness, workspace } = fleet({ maxExecutions: 1, idleTimeoutMs: 60_000 });
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  const { externalId } = harness.sql.get<{ externalId: string }>(
    "SELECT external_id AS externalId FROM workers",
  )!;
  const change = (name: string) =>
    harness.post(name, { workspaceId: workspace, workerId: externalId });
  change("drain_worker");
  change("drain_worker");
  change("undrain_worker");
  harness.restart();
  assert.equal(poolWorkers(harness, workspace)[0].state, "active");
  harness.finish("w", first);
  assert.equal(poolWorkers(harness, workspace)[0].state, "draining");
  assert.deepEqual(
    harness.sql
      .all<{ version: number; state: number; reason: string }>(
        "SELECT version, state, reason FROM worker_states",
      )
      .map((row) => [row.version, row.state, row.reason]),
    [
      [1, 2, "requested"],
      [2, 0, "requested"],
      [3, 2, "spent"],
    ],
  );
});

test("a worker is drained and undrained by the names those had before too, and only as its own pool's if one's named", () => {
  const { harness, workspace } = fleet();
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  assert.deepEqual(harness.executes("w"), [first]);
  const { externalId } = harness.sql.get<{ externalId: string }>(
    "SELECT external_id AS externalId FROM workers",
  )!;
  const change = (name: string, poolName?: string) =>
    harness.request(name, { workspaceId: workspace, workerId: externalId, ...(poolName ? { poolName } : {}) });
  const state = () => poolWorkers(harness, workspace)[0].state;
  assert.deepEqual(change("drain_worker", "other"), { status: 404, body: { error: "not_found" } });
  assert.equal(state(), "active");
  assert.equal(change("drain_worker", "p").status, 204);
  assert.equal(state(), "draining");
  assert.equal(change("resume_worker").status, 204);
  assert.equal(state(), "active");
  assert.equal(change("stop_worker").status, 204);
  assert.equal(state(), "draining");
  // Once it's done, it's asked to leave, which can't be taken back.
  harness.finish("w", first);
  assert.equal(sentTo(harness, "w", "stop").length, 1);
  assert.deepEqual(change("undrain_worker"), {
    status: 409,
    body: { error: "stopping", details: { message: "The worker has already been asked to stop" } },
  });
  assert.equal(state(), "draining");
});

test("work sent to a worker that will be ended is capped to finish before then", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, {
    ok: true,
    data: {},
    launchedAt: harness.now,
    expiresAt: harness.now + 60_000,
  });
  harness.restart();
  connectLaunched(harness, "w", workspace, launch);
  const [execute] = sentTo(harness, "w", "execute");
  assert.equal(execute!.frame[1].params[0], executionId);
  assert.equal(execute!.frame[1].params[6], 50_000, "what's left of it, less a margin");
});

test("a worker that connects and never says what it can run is broken, and counts against its pool", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  const token = Buffer.from(launch.env.COFLUX_SESSION).toString("base64url");
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/worker",
    query: { workspaceId: workspace },
    headers: { "sec-websocket-protocol": `session.${token}, v1` },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set("w", upgrade.attachment);
  harness.engine.opened("w", upgrade.attachment);
  harness.advance(600_000, { hibernating: true });
  assert.equal(poolWorkers(harness, workspace)[0].deactivatedAt, null);
  harness.advance(1, { hibernating: true });
  assert.equal(poolWorkers(harness, workspace)[0].error, "no_targets");
  assert.ok(harness.closes.some((c) => c.conn === "w" && c.reason === "session_invalid"));
  // Nor is what would let it back in kept.
  assert.deepEqual(
    harness.sql.all<{ secret_hash: string }>("SELECT secret_hash FROM sessions").map((row) => row.secret_hash),
    [""],
  );
  assert.equal(calls(harness, "launch").length, 0, "backing off");
  harness.advance(5_000, { hibernating: true });
  assert.equal(calls(harness, "launch").length, 1);
});

test("a deleted pool's worker is stopped at once, though it never connected, through the launcher it was launched with", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  calls(harness, "poll");
  harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool: null });
  const stops = calls(harness, "stop");
  assert.equal(stops.length, 1);
  assert.equal(stops[0].launcher.directory, "/tmp");
  const state = harness.sql.get<{ reason: string }>("SELECT reason FROM worker_states")!;
  assert.equal(state.reason, "removed");
  harness.engine.stopped(launch.worker, { ok: true });
  harness.restart();
  harness.advance(0);
  const polls = calls(harness, "poll");
  assert.equal(polls.length, 1);
  assert.equal(polls[0].launcher.directory, "/tmp");
  harness.engine.polled(launch.worker, { status: "exited", error: null, logs: null });
  const worker = harness.sql.get<{ error: string | null; deactivated_at: number | null }>(
    "SELECT error, deactivated_at FROM workers",
  )!;
  assert.ok(worker.deactivated_at);
  assert.equal(worker.error, null, "stopped as it was asked to be");
});

test("a deleted pool's busy worker isn't taken up by a pool made again under its name", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand", idleTimeoutMs: 600_000 });
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch, { concurrency: 2 });
  assert.deepEqual(harness.executes("w"), [first]);
  harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool: null });
  assert.deepEqual(
    poolWorkers(harness, workspace).map((w) => w.state),
    ["draining"],
    "left to finish what it has",
  );
  assert.equal(harness.request("restore_pool", { workspaceId: workspace, poolName: "p", version: 1 }).status, 200);
  harness.submit(workspace);
  assert.deepEqual(harness.executes("w"), [first], "nothing more for it");
  assert.equal(calls(harness, "launch").length, 1, "but another launched");
  harness.finish("w", first);
  assert.equal(sentTo(harness, "w", "stop").length, 1);
});

test("a worker is from the version of its pool that launched it, whose launcher it's polled through once the pool has changed", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [first] = calls(harness, "launch");
  harness.engine.launched(first.worker, { ok: true, data: { pid: 1 } });
  connectLaunched(harness, "w0", workspace, first);
  calls(harness, "poll");
  harness.post("update_pool", {
    workspaceId: workspace,
    poolName: "p",
    pool: { launcher: { directory: "/elsewhere" } },
  });
  harness.restart();

  // The next is launched as the pool is now.
  harness.now += 10_000;
  harness.submit(workspace);
  const [second] = calls(harness, "launch");
  assert.equal(second.launcher.directory, "/elsewhere");
  assert.deepEqual(
    harness.sql
      .all<{ external_id: string; pool_version: number }>(
        "SELECT external_id, pool_version FROM workers ORDER BY id",
      )
      .map((w) => [w.external_id, w.pool_version]),
    [
      [first.worker, 1],
      [second.worker, 2],
    ],
  );
  harness.advance(30_000);
  const poll = calls(harness, "poll").find((p) => p.worker === first.worker);
  assert.equal(poll.launcher.directory, "/tmp");
});

test("a launched worker that never connects is given up on as such, with what its launcher said it was waiting on, and counts against its pool", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  calls(harness, "poll");
  harness.engine.polled(launch.worker, { status: "running", detail: "Unschedulable: no nodes" });
  assert.equal(poolWorkers(harness, workspace)[0].detail, "Unschedulable: no nodes");
  harness.advance(600_000, { hibernating: true });
  const [stop] = calls(harness, "stop");
  assert.ok(stop, "stopped once its activation timeout has passed");
  assert.equal(calls(harness, "launch").length, 0, "backing off");
  harness.engine.stopped(launch.worker, { ok: true });
  calls(harness, "poll");
  harness.advance(5_000, { hibernating: true });
  assert.equal(calls(harness, "poll").length, 1);
  harness.engine.polled(launch.worker, { status: "exited", error: null, logs: null });
  const worker = poolWorkers(harness, workspace).find((w) => w.deactivatedAt !== null)!;
  assert.equal(worker.error, "not_connected", "though it exited cleanly when it was stopped");
  assert.equal(worker.logs, "Unschedulable: no nodes");
  assert.equal(worker.stoppedAt, null, "a failure, not a stop");
  assert.equal(calls(harness, "launch").length, 1, "launched again once the backoff is over");
});

test("a worker given up on for never connecting is still told apart after losing memory", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  harness.advance(600_000, { hibernating: true });
  calls(harness, "stop");
  harness.engine.stopped(launch.worker, { ok: true });
  harness.restart();
  harness.advance(0);
  calls(harness, "poll");
  harness.engine.polled(launch.worker, { status: "exited", error: "exit_code:143", logs: null });
  const worker = poolWorkers(harness, workspace).find((w) => w.deactivatedAt !== null)!;
  assert.equal(worker.error, "not_connected", "whatever the stop made of its exit");
});

test("disabling a pool stops its workers that haven't started at once, and the rest once they're idle, and gives them nothing more", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand" });
  const first = harness.submit(workspace).executionId as string;
  harness.submit(workspace);
  const launches = calls(harness, "launch");
  assert.equal(launches.length, 2);
  for (const [i, launch] of launches.entries()) harness.engine.launched(launch.worker, { ok: true, data: { n: i } });
  connectLaunched(harness, "w", workspace, launches[0]);
  assert.deepEqual(harness.executes("w"), [first]);
  assert.equal(harness.request("disable_pool", { workspaceId: workspace, poolName: "p" }).status, 204);
  const stops = calls(harness, "stop");
  assert.deepEqual(
    stops.map((s) => s.data),
    [{ n: 1 }],
    "the one that never connected",
  );
  assert.equal(sentTo(harness, "w", "stop").length, 0, "busy");
  harness.finish("w", first);
  assert.equal(sentTo(harness, "w", "stop").length, 1, "idle");
  assert.deepEqual(harness.executes("w"), [first], "and given nothing more");
  const reasons = harness.sql.all<{ reason: string }>("SELECT reason FROM worker_states");
  assert.deepEqual(
    reasons.map((r) => r.reason),
    ["disabled", "disabled"],
  );
});

// Configuration

test("a pool can't be made twice, and one that isn't there can't be changed, enabled or disabled", () => {
  const { harness, workspace, create, request } = pools();
  assert.equal(create("p", { modules: ["test"], launcher: PROCESS }).status, 204);
  assert.deepEqual(create("p", { modules: ["test"], launcher: { ...PROCESS, directory: "/elsewhere" } }), {
    status: 409,
    body: { error: "already_exists" },
  });
  assert.equal(harness.get(`workspaces/${workspace}/pools/p`).pool.launcher.directory, "/tmp", "left as it was");
  const notFound = { status: 404, body: { error: "not_found" } };
  assert.deepEqual(request("update_pool", { poolName: "nope", pool: { launcher: { concurrency: 2 } } }), notFound);
  assert.deepEqual(request("enable_pool", { poolName: "nope" }), notFound);
  assert.deepEqual(request("disable_pool", { poolName: "nope" }), notFound);
  assert.deepEqual(Object.keys(harness.get(`workspaces/${workspace}/pools`)), ["p"], "nothing left behind");
  harness.submit(workspace);
  assert.equal(calls(harness, "launch").length, 1, "and the pool that is there still launches");
});

test("a disabled pool launches nothing, and launches for what's waiting once it's enabled again", () => {
  const { harness, workspace } = fleet();
  const state = () => harness.get(`workspaces/${workspace}/pools/p`).pool.state;
  assert.equal(state(), "active");
  assert.equal(harness.request("disable_pool", { workspaceId: workspace, poolName: "p" }).status, 204);
  assert.equal(state(), "disabled");
  harness.submit(workspace);
  assert.equal(calls(harness, "launch").length, 0);
  assert.equal(harness.request("enable_pool", { workspaceId: workspace, poolName: "p" }).status, 204);
  assert.equal(state(), "active");
  assert.equal(calls(harness, "launch").length, 1);
});

test("a pool that can't be is refused, saying which field is wrong, and isn't made", () => {
  const { harness, workspace, create } = pools(["process", "ecs", "lambda"]);
  const ecs = { type: "ecs", cluster: "c", taskDefinition: "t", region: "eu-west-1" };
  const cases: [Record<string, unknown>, Record<string, string>][] = [
    // A name already covers its submodules, so there's no pattern syntax.
    [{ modules: ["myapp.*"], launcher: PROCESS }, { "pool.modules": "invalid" }],
    [{ launchPolicy: "eager", launcher: PROCESS }, { "pool.launchPolicy": "invalid" }],
    [{ maxWorkers: 0, launcher: PROCESS }, { "pool.maxWorkers": "invalid" }],
    [{ idleTimeoutMs: -1, launcher: PROCESS }, { "pool.idleTimeoutMs": "invalid" }],
    [{ launcher: { ...PROCESS, env: { COFLUX_HOST: "x" } } }, { "pool.launcher.env": "reserved" }],
    [{ launcher: { ...PROCESS, concurrency: 0 } }, { "pool.launcher.concurrency": "out_of_range" }],
    // A type this engine doesn't launch with, one there's no such thing as, and
    // a setting that isn't one of the type's.
    [{ launcher: { type: "docker", image: "i" } }, { "pool.launcher.type": "unsupported" }],
    [{ launcher: { type: "podman", image: "i" } }, { "pool.launcher.type": "unknown_value" }],
    [{ launcher: { directory: "/tmp" } }, { "pool.launcher.type": "required" }],
    [{ launcher: { ...PROCESS, image: "i" } }, { "pool.launcher.image": "unknown_field" }],
    [{ launcher: { type: "process" } }, { "pool.launcher.directory": "required" }],
    [
      { launcher: { ...ecs, launchType: "EC2", capacityProvider: "FARGATE_SPOT" } },
      { "pool.launcher.capacityProvider": "exclusive", "pool.launcher.launchType": "exclusive" },
    ],
    [{ launcher: { ...ecs, launchType: "SPOT" } }, { "pool.launcher.launchType": "unknown_value" }],
    [{ launcher: { ...ecs, region: "EU WEST" } }, { "pool.launcher.region": "malformed" }],
    [{ launcher: { ...ecs, roleExternalId: "ext-id" } }, { "pool.launcher.roleArn": "required" }],
    [
      { launcher: { type: "lambda", function: "f", region: "eu-west-1", endpoint: "ftp://x" } },
      { "pool.launcher.endpoint": "malformed" },
    ],
  ];
  for (const [pool, details] of cases) {
    assert.deepEqual(create("p", pool), { status: 400, body: { error: "bad_request", details } }, JSON.stringify(pool));
  }
  assert.deepEqual(harness.get(`workspaces/${workspace}/pools`), {});
});

test("where an engine isn't to be sent just anywhere, a pool can't say where its launcher's API is, and one that already does isn't launched for", () => {
  const { harness, workspace } = setup({
    launcherTypes: ["lambda"],
    launcherEndpoints: false,
    engineHost: "engine.example.com",
  });
  const request = (name: string, body: Record<string, unknown> = {}) =>
    harness.request(name, { workspaceId: workspace, poolName: "p", ...body });
  const discover = (of: Harness) =>
    JSON.parse(of.http({ method: "GET", path: "/api/discover", query: {}, headers: {}, body: "" }).body!);
  assert.equal(discover(harness).launcherEndpoints, false);
  assert.equal(discover(new Harness(false)).launcherEndpoints, true, "it may, unless the host says");

  const lambda = { type: "lambda", function: "f", region: "eu-west-1" };
  const refused = {
    status: 400,
    body: { error: "bad_request", details: { "pool.launcher.endpoint": "unsupported" } },
  };
  const elsewhere = "https://elsewhere.test";
  assert.deepEqual(
    request("create_pool", { pool: { modules: ["test"], launcher: { ...lambda, endpoint: elsewhere } } }),
    refused,
  );
  assert.equal(request("create_pool", { pool: { modules: ["test"], launcher: lambda } }).status, 204);
  assert.deepEqual(request("update_pool", { pool: { launcher: { endpoint: elsewhere } } }), refused);

  // One that says so already, from before it couldn't.
  harness.sql.run(
    "UPDATE pool_versions SET definition = json_set(definition, '$.launcher.endpoint', ?)",
    elsewhere,
  );
  harness.restart();
  harness.submit(workspace);
  assert.deepEqual(calls(harness, "launch"), []);
  const [worker] = poolWorkers(harness, workspace);
  assert.equal(worker.startError, "launch_endpoint_unsupported");
  harness.checks = [];
  assert.deepEqual(request("check_pool").body, {
    ok: false,
    error: "launch_endpoint_unsupported",
    detail: "The pool's endpoint can't be used on this engine",
    warnings: [],
  });
  assert.deepEqual(harness.checks, [], "without asking its launcher");
  // It can still be changed, by not saying so any more.
  assert.equal(request("update_pool", { pool: { launcher: { endpoint: null } } }).status, 204);
  assert.equal(request("check_pool").body.ok, true);
});

test("a pool's lifecycle settings are its own rather than its launcher's, and a null in a patch unsets one", () => {
  const { create, update, read } = pools();
  const settings = {
    idleTimeoutMs: 300_000,
    launchPolicy: "demand",
    maxWorkers: 3,
    maxExecutions: 1,
    maxDurationMs: 900_000,
  };
  assert.equal(create("p", { modules: ["test"], launcher: PROCESS, ...settings }).status, 204);
  assert.deepEqual(read("p"), {
    modules: ["test"],
    provides: {},
    accepts: {},
    launcher: PROCESS,
    state: "active",
    version: 1,
    ...settings,
  });
  // Zero is a value: workers let go as soon as they're idle.
  assert.equal(update("p", { idleTimeoutMs: 0 }).status, 204);
  assert.equal(read("p").idleTimeoutMs, 0);
  assert.equal(update("p", { idleTimeoutMs: null, launchPolicy: null, maxDurationMs: null }).status, 204);
  const pool = read("p");
  assert.ok(!("idleTimeoutMs" in pool) && !("launchPolicy" in pool) && !("maxDurationMs" in pool));
  assert.equal(pool.maxWorkers, 3, "what the patch didn't name is kept");
  assert.deepEqual(pool.launcher, PROCESS);
});

test("a patch to a launcher keeps what it doesn't name, merges environments by key, and can't change its type", () => {
  const { create, update, read } = pools(["process", "docker"]);
  create("p", { modules: ["test"], launcher: { ...PROCESS, concurrency: 2, env: { A: "1", B: "2" } } });
  assert.equal(update("p", { launcher: { concurrency: 8, env: { EXTRA: "val", A: null } } }).status, 204);
  assert.deepEqual(read("p").launcher, { ...PROCESS, concurrency: 8, env: { B: "2", EXTRA: "val" } });
  update("p", { launcher: { env: { B: null, EXTRA: null } } });
  assert.deepEqual(read("p").launcher, { ...PROCESS, concurrency: 8 }, "an emptied map is gone");
  assert.deepEqual(update("p", { launcher: { type: "docker", image: "worker:1" } }), {
    status: 409,
    body: { error: "type_change" },
  });
  assert.deepEqual(update("p", { launcher: { type: "kubernetes" } }), {
    status: 400,
    body: { error: "bad_request", details: { "pool.launcher.type": "unsupported" } },
  });
  assert.deepEqual(update("p", { launcher: { concurrency: 0 } }), {
    status: 400,
    body: { error: "bad_request", details: { "pool.launcher.concurrency": "out_of_range" } },
  });
  assert.deepEqual(read("p").launcher, { ...PROCESS, concurrency: 8 });
});

test("a patch can set any of its launcher type's settings, and is checked as the launcher it leaves", () => {
  const { create, update, read } = pools(["kubernetes"]);
  const k8s = { type: "kubernetes", image: "worker:1" };
  assert.equal(create("p", { modules: ["test"], launcher: k8s }).status, 204);
  const settings = {
    labels: { team: "a" },
    annotations: { note: "b" },
    activeDeadlineSeconds: 3600,
    volumes: [{ name: "data", emptyDir: {} }],
    volumeMounts: [{ name: "data", mountPath: "/data" }],
  };
  assert.equal(update("p", { launcher: settings }).status, 204);
  assert.deepEqual(read("p").launcher, { ...k8s, ...settings });
  const refused = (details: Record<string, string>) => ({ status: 400, body: { error: "bad_request", details } });
  assert.deepEqual(update("p", { launcher: { image: null } }), refused({ "pool.launcher.image": "required" }));
  assert.deepEqual(
    update("p", { launcher: { directory: "/tmp" } }),
    refused({ "pool.launcher.directory": "unknown_field" }),
  );
  assert.deepEqual(
    update("p", { launcher: { imagePulPolicy: "Never" } }),
    refused({ "pool.launcher.imagePulPolicy": "unknown_field" }),
  );
  assert.deepEqual(update("p", { launcher: { image: "x".repeat(201) } }), refused({ "pool.launcher.image": "too_long" }));
  // A namespace is one, not a way into the rest of the API's paths.
  for (const namespace of ["default/jobs?x=", "../other", "Work"]) {
    assert.deepEqual(update("p", { launcher: { namespace } }), refused({ "pool.launcher.namespace": "malformed" }));
  }
  assert.deepEqual(update("p", { launcher: { labels: { team: 1 } } }), refused({ "pool.launcher.labels": "invalid" }));
  // Resources are the launcher's own few, so that nothing is taken and then
  // left out: Kubernetes' own shape, for one.
  const resources = (given: unknown) => update("p", { launcher: { resources: given } });
  assert.deepEqual(
    resources({ requests: { memory: "64Mi" }, limits: { memory: "256Mi" } }),
    refused({ "pool.launcher.resources.requests": "unknown_field" }),
  );
  assert.deepEqual(
    resources({ "limits.memory": "256Mi" }),
    refused({ "pool.launcher.resources.limits.memory": "unknown_field" }),
  );
  assert.deepEqual(
    resources({ limits: { gpu: 1 } }),
    refused({ "pool.launcher.resources.limits.gpu": "unknown_field" }),
  );
  assert.deepEqual(resources({ limits: "1Gi" }), refused({ "pool.launcher.resources.limits": "invalid" }));
  assert.deepEqual(resources({ memory: true }), refused({ "pool.launcher.resources.memory": "invalid" }));
  assert.deepEqual(resources({ cpu: "" }), refused({ "pool.launcher.resources.cpu": "invalid" }));
  assert.deepEqual(read("p").launcher, { ...k8s, ...settings }, "left as it was");
  const taken = { cpu: "500m", memory: "64Mi", gpu: 1, limits: { cpu: 2, memory: "256Mi" } };
  assert.equal(resources(taken).status, 204);
  assert.deepEqual(read("p").launcher.resources, taken);
  // Each of the launcher's maps is changed a key at a time, as its environment
  // is, and so is a map within one.
  assert.equal(
    update("p", {
      launcher: {
        resources: { memory: "128Mi", gpu: null, limits: { cpu: null } },
        labels: { tier: "1" },
        annotations: { note: null, "prometheus.io/scrape": "true" },
        nodeSelector: { disk: "ssd" },
      },
    }).status,
    204,
  );
  assert.deepEqual(read("p").launcher, {
    ...k8s,
    ...settings,
    resources: { cpu: "500m", memory: "128Mi", limits: { memory: "256Mi" } },
    labels: { team: "a", tier: "1" },
    annotations: { "prometheus.io/scrape": "true" },
    nodeSelector: { disk: "ssd" },
  });
  // One that's emptied is gone, as are the limits once there are none.
  assert.equal(
    update("p", { launcher: { resources: { limits: { memory: null } }, nodeSelector: { disk: null } } }).status,
    204,
  );
  assert.deepEqual(read("p").launcher.resources, { cpu: "500m", memory: "128Mi" });
  assert.ok(!("nodeSelector" in read("p").launcher));
  assert.equal(update("p", { launcher: { resources: null, labels: { tier: null }, annotations: null } }).status, 204);
  const { annotations: _, ...kept } = settings;
  assert.deepEqual(read("p").launcher, { ...k8s, ...kept });
  assert.equal(update("p", { launcher: { labels: null } }).status, 204);
  assert.ok(!("labels" in read("p").launcher));
});

test("an ECS pool takes a lone subnet or security group where it takes a list, and keeps assignPublicIp only when it's set", () => {
  const { create, update, read } = pools(["ecs"]);
  const ecs = { type: "ecs", cluster: "c", taskDefinition: "t", region: "us-east-1" };
  create("p", { launcher: { ...ecs, subnets: "subnet-9", securityGroups: "sg-1", assignPublicIp: true } });
  assert.deepEqual(read("p").launcher, { ...ecs, subnets: ["subnet-9"], securityGroups: ["sg-1"], assignPublicIp: true });
  update("p", { launcher: { subnets: "subnet-10" } });
  assert.deepEqual(read("p").launcher.subnets, ["subnet-10"]);
  create("q", { launcher: { ...ecs, assignPublicIp: false } });
  assert.deepEqual(read("q").launcher, ecs);
});

test("a pool that wasn't saved (a migrated one) is stored as saving it would store it, so saving it again isn't a change", () => {
  const { harness, workspace, request } = pools(["kubernetes"]);
  // As Elixir kept it: settings in its order, an old name, and a flag unset.
  const migrated = {
    launcher: { type: "kubernetes", serverHost: "engine:7777", insecure: false, image: "worker:1" },
    accepts: {},
    provides: {},
    modules: ["test"],
  };
  harness.sql.run(
    `INSERT INTO pools (workspace_id, name, created_at) SELECT id, 'p', 0 FROM workspaces WHERE external_id = ?`,
    workspace,
  );
  harness.sql.run(
    `INSERT INTO pool_versions (workspace_id, name, version, definition, created_at)
     SELECT id, 'p', 1, ?, 0 FROM workspaces WHERE external_id = ?`,
    storedDefinition(migrated),
    workspace,
  );
  harness.restart();
  assert.equal(request("update_pools", { pools: request("get_pools").body }).status, 204);
  assert.equal(harness.sql.get<{ n: number }>("SELECT COUNT(*) AS n FROM pool_versions")!.n, 1);
});

test("a pool naming a secret its workspace doesn't have is refused when it's saved, by what the save would leave", () => {
  const { harness, create, update } = pools(["kubernetes"]);
  const k8s = (tokenSecret: string) => ({
    modules: ["test"],
    launcher: { type: "kubernetes", image: "worker:1", apiServer: "https://k8s.example.com", tokenSecret },
  });
  const missing = (...secrets: string[]) => ({ status: 400, body: { error: "secrets_not_found", details: { secrets } } });
  assert.deepEqual(create("p", k8s("nope")), missing("nope"));
  harness.post("set_secrets", { workspaces: ["default"], values: { "k8s-token": "bearer" } });
  assert.equal(create("p", k8s("k8s-token")).status, 204);
  assert.deepEqual(update("p", { launcher: { envSecrets: { X: "missing" } } }), missing("missing"));
  harness.post("delete_secret", { name: "k8s-token", workspaces: ["default"] });
  // The patch names no secret, but would leave the pool naming one that's gone.
  assert.deepEqual(update("p", { launcher: { namespace: "other" } }), missing("k8s-token"));
  assert.equal(update("p", { launcher: { namespace: "other", tokenSecret: null } }).status, 204);
});

test("a secret serves the workspaces its scope names, whatever they inherit from, when a pool is saved", () => {
  const harness = new Harness(false, { launcherTypes: ["kubernetes"], secret: "engine-secret" });
  const { id: production } = harness.post("create_workspace", { name: "production" });
  const { id: joe } = harness.post("create_workspace", { name: "development/joe", baseId: production });
  harness.post("set_secrets", { workspaces: ["development/*"], values: { "k8s-token": "bearer" } });
  const launcher = { type: "kubernetes", image: "worker:1", tokenSecret: "k8s-token" };
  const create = (workspaceId: string) =>
    harness.request("create_pool", { workspaceId, poolName: "p", pool: { launcher } });
  assert.equal(create(joe).status, 204);
  assert.deepEqual(create(production).body, { error: "secrets_not_found", details: { secrets: ["k8s-token"] } });
});

test("a workspace's pools are replaced together, keeping whether each is disabled, unless they've changed since they were read", () => {
  const { harness, workspace, create, request, read } = pools();
  create("a", { modules: ["a"], launcher: PROCESS });
  create("b", { modules: ["b"], launcher: PROCESS });
  request("disable_pool", { poolName: "a" });
  const exported = () => {
    const reply = harness.http({
      method: "POST",
      path: "/api/get_pools",
      query: {},
      headers: {},
      body: JSON.stringify({ workspaceId: workspace }),
    });
    return { pools: JSON.parse(reply.body!), etag: reply.headers!["etag"]! };
  };
  const before = exported();
  assert.deepEqual(before.pools, {
    a: { modules: ["a"], launcher: PROCESS },
    b: { modules: ["b"], launcher: PROCESS },
  });
  const replacement = {
    a: { modules: ["a"], launcher: PROCESS, idleTimeoutMs: 300_000 },
    c: { modules: ["c"], launcher: PROCESS, provides: { gpu: ["a100"] } },
  };
  assert.equal(request("update_pools", { pools: replacement }, { "if-match": before.etag }).status, 204);
  assert.deepEqual(exported().pools, replacement);
  assert.equal(read("a").state, "disabled", "a pool that's kept keeps its state");
  assert.equal(read("b"), null, "and one that's left out is deleted");
  // The etag read before is stale now.
  assert.deepEqual(request("update_pools", { pools: {} }, { "if-match": before.etag }), {
    status: 412,
    body: { error: "conflict", details: { message: "Pool configuration has changed" } },
  });
  assert.deepEqual(
    request("update_pools", { pools: { d: { launcher: { type: "kubernetes", image: "i", tokenSecret: "s" } } } }),
    { status: 400, body: { error: "bad_request", details: { "pools.d.launcher.type": "unsupported" } } },
  );
  assert.deepEqual(request("update_pools", { pools: { "not a name": { launcher: PROCESS } } }).body, {
    error: "bad_request",
    details: { "pools.not a name": "invalid_name" },
  });
  assert.deepEqual(Object.keys(exported().pools), ["a", "c"], "nothing changed by a refusal");
});

test("the pools topic shows each pool with its state and settings, and follows them changing", () => {
  const { harness, workspace, create, update, request } = pools();
  const path = `workspaces/${workspace}/pools`;
  const topic = harness.subscribe("t", 1, path);
  create("a", { modules: ["a"], launcher: PROCESS, maxWorkers: 2 });
  create("b", { launcher: PROCESS, accepts: { gpu: "a100" } });
  request("disable_pool", { poolName: "a" });
  update("b", { launcher: { concurrency: 4 } });
  const expected = {
    // (One is disabled, which isn't a version of it, and the other changed.)
    a: { modules: ["a"], provides: {}, accepts: {}, launcher: PROCESS, state: "disabled", version: 1, maxWorkers: 2 },
    b: {
      modules: [],
      provides: {},
      accepts: { gpu: ["a100"] },
      launcher: { ...PROCESS, concurrency: 4 },
      state: "active",
      version: 2,
    },
  };
  assert.deepEqual(topic(), expected);
  assert.deepEqual(harness.get(path), expected);
  update("a", null);
  assert.deepEqual(topic(), { b: expected.b });
  assert.deepEqual(harness.get(path), { b: expected.b });
});

// Launching and stopping

const LAMBDA = { type: "lambda", function: "worker", region: "us-east-1" };

test("a launched worker is told where to connect and with what session, and given its pool's adapter, concurrency and environment", () => {
  const { harness, workspace, create } = pools();
  create("p", {
    modules: ["test", "other"],
    launcher: { ...PROCESS, adapter: ["python3", "adapter.py", "--x"], concurrency: 4, env: { PLAIN: "value" } },
  });
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  assert.deepEqual(launch.args, ["test", "other"]);
  assert.equal(typeof launch.env.COFLUX_SESSION, "string");
  assert.deepEqual(
    { ...launch.env, COFLUX_SESSION: "<session>" },
    {
      COFLUX_HOST: "localhost:7777",
      COFLUX_WORKSPACE: "default",
      COFLUX_SESSION: "<session>",
      COFLUX_WORKER_ADAPTER: "python3,adapter.py,--x",
      COFLUX_WORKER_CONCURRENCY: "4",
      PLAIN: "value",
    },
  );
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch, { concurrency: 4 });
  assert.deepEqual(harness.executes("w"), [executionId], "the session is one it can take work on");
});

test("a pool that provides tags launches for work that requires them, and not for work it can't take", () => {
  const { harness, workspace, create } = pools();
  create("p", { modules: ["test"], launcher: PROCESS, provides: { gpu: ["A100"] } });
  harness.submit(workspace, "ok", { requires: { gpu: ["H100"] } });
  assert.equal(calls(harness, "launch").length, 0);
  const { executionId } = harness.submit(workspace, "ok", { requires: { gpu: ["A100"] } });
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  assert.deepEqual(harness.executes("w"), [executionId]);
  const [session] = Object.values(harness.get(`workspaces/${workspace}/sessions`)) as any[];
  assert.equal(session.poolName, "p");
  assert.deepEqual(session.provides, { gpu: ["A100"] });
});

test("work with a timeout past a pool's longest isn't launched for or given to its workers, and work within it is", () => {
  const { harness, workspace } = fleet({ maxDurationMs: 60_000 });
  harness.submit(workspace, "long", { timeoutMs: 120_000 });
  assert.equal(calls(harness, "launch").length, 0);
  const short = harness.submit(workspace, "short", { timeoutMs: 5_000 }).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch, { targets: ["long", "short"] });
  assert.deepEqual(harness.executes("w"), [short]);
  harness.finish("w", short);
  assert.deepEqual(harness.executes("w"), [short], "free, and still not given the long one");
});

test("once a launch says how long its workers live, work that wouldn't fit in one is kept off the pool rather than cut short", () => {
  const { harness, workspace, create } = pools(["lambda"]);
  create("p", { modules: ["test"], launcher: LAMBDA });
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, {
    ok: true,
    data: {},
    launchedAt: harness.now,
    expiresAt: harness.now + 60_000,
  });
  connectLaunched(harness, "w", workspace, launch);
  harness.finish("w", first);
  harness.restart();
  // Within the type's longest, but not the workers' life less the end of it
  // in which they're given nothing.
  harness.submit(workspace, "slow", { timeoutMs: 600_000 });
  harness.submit(workspace, "edge", { timeoutMs: 30_001 });
  assert.equal(calls(harness, "launch").length, 0);
  harness.submit(workspace, "fits", { timeoutMs: 30_000 });
  assert.equal(calls(harness, "launch").length, 1);
});

test("a Lambda pool launches for each waiting execution and uses each worker for one, unless it says otherwise", () => {
  const { harness, workspace, create, read } = pools(["lambda"]);
  create("p", { modules: ["test"], launcher: LAMBDA });
  // The type's defaults are applied, not stored.
  assert.deepEqual(read("p"), {
    modules: ["test"],
    provides: {},
    accepts: {},
    launcher: LAMBDA,
    state: "active",
    version: 1,
  });
  const ids = [0, 1, 2].map(() => harness.submit(workspace).executionId as string);
  const launches = calls(harness, "launch");
  assert.equal(launches.length, 3, "all at once");
  assert.deepEqual(
    launches.map((l) => l.env.COFLUX_WORKER_CONCURRENCY),
    ["1", "1", "1"],
  );
  landAll(harness, workspace, launches);
  assert.deepEqual([0, 1, 2].flatMap((i) => harness.executes(`w${i}`)).sort(), [...ids].sort());
  const [mine] = harness.executes("w0");
  harness.finish("w0", mine!);
  assert.equal(sentTo(harness, "w0", "stop").length, 1, "let go as soon as it's done");

  const own = pools(["lambda"]);
  own.create("p", {
    modules: ["test"],
    launcher: { ...LAMBDA, concurrency: 2 },
    launchPolicy: "gradual",
    maxExecutions: 5,
    idleTimeoutMs: 60_000,
  });
  const first = own.harness.submit(own.workspace).executionId as string;
  own.harness.submit(own.workspace);
  const [launch] = calls(own.harness, "launch");
  assert.equal(calls(own.harness, "launch").length, 0, "one at a time");
  assert.equal(launch.env.COFLUX_WORKER_CONCURRENCY, "2");
  own.harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(own.harness, "w", own.workspace, launch, { concurrency: 2 });
  const [, second] = own.harness.executes("w");
  own.harness.finish("w", first);
  own.harness.finish("w", second!);
  assert.equal(sentTo(own.harness, "w", "stop").length, 0, "kept for its idle timeout");
  const third = own.harness.submit(own.workspace).executionId as string;
  assert.equal(own.harness.executes("w")[2], third);
});

test("a demand pool launches a single-use worker for each waiting execution up to its maximum, and the rest once one has gone", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand", maxWorkers: 2, maxExecutions: 1, idleTimeoutMs: 0 });
  for (let i = 0; i < 3; i++) harness.submit(workspace);
  const launches = calls(harness, "launch");
  assert.equal(launches.length, 2);
  landAll(harness, workspace, launches);
  const [first] = harness.executes("w0");
  harness.finish("w0", first!);
  assert.equal(sentTo(harness, "w0", "stop").length, 1, "spent");
  assert.equal(calls(harness, "launch").length, 0, "it still counts until it's gone");
  harness.disconnect("w0");
  harness.engine.workerExited(launches[0].worker);
  const [poll] = calls(harness, "poll").filter((p) => p.worker === launches[0].worker);
  assert.ok(poll, "a worker known to have exited is polled at once");
  harness.engine.polled(launches[0].worker, { status: "exited", error: null, logs: null });
  assert.equal(calls(harness, "launch").length, 1);
  const gone = poolWorkers(harness, workspace).find((w) => w.deactivatedAt !== null);
  assert.equal(gone.executions, 1);
  assert.equal(gone.error, null);
  assert.equal(gone.stopError, null);
  assert.equal(gone.stoppedAt, gone.deactivatedAt);

  // With no maximum of its own, a demand pool stops at ten.
  const unbounded = fleet({ launchPolicy: "demand" });
  for (let i = 0; i < 12; i++) unbounded.harness.submit(unbounded.workspace);
  assert.equal(calls(unbounded.harness, "launch").length, 10);
});

test("a pool's idle timeout is how long an idle worker is kept, longer or shorter than the default", () => {
  const warm = fleet({ idleTimeoutMs: 60_000 });
  const first = warm.harness.submit(warm.workspace).executionId as string;
  const [launch] = calls(warm.harness, "launch");
  warm.harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(warm.harness, "w", warm.workspace, launch);
  warm.harness.finish("w", first);
  warm.harness.advance(12_000, { hibernating: true });
  assert.equal(sentTo(warm.harness, "w", "stop").length, 0);
  assert.equal(poolWorkers(warm.harness, warm.workspace)[0].stoppingAt, null);
  const second = warm.harness.submit(warm.workspace).executionId as string;
  assert.deepEqual(warm.harness.executes("w"), [first, second], "the next run goes to the same worker");
  assert.equal(calls(warm.harness, "launch").length, 0);
  warm.harness.finish("w", second);
  warm.harness.advance(59_999, { hibernating: true });
  assert.equal(sentTo(warm.harness, "w", "stop").length, 0);
  warm.harness.advance(1, { hibernating: true });
  assert.equal(sentTo(warm.harness, "w", "stop").length, 1);

  const brief = fleet({ idleTimeoutMs: 2_000 });
  const only = brief.harness.submit(brief.workspace).executionId as string;
  const [briefLaunch] = calls(brief.harness, "launch");
  brief.harness.engine.launched(briefLaunch.worker, { ok: true, data: {} });
  connectLaunched(brief.harness, "w", brief.workspace, briefLaunch);
  brief.harness.finish("w", only);
  brief.harness.advance(1_999, { hibernating: true });
  assert.equal(sentTo(brief.harness, "w", "stop").length, 0);
  brief.harness.advance(1, { hibernating: true });
  assert.equal(sentTo(brief.harness, "w", "stop").length, 1, "milliseconds, not seconds");
});

test("a launched worker slow to say what it can run isn't drained while it starts, and is given its work once it does", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectSilently(harness, "w", workspace, launch);
  // Longer than the default idle timeout.
  harness.advance(8_000, { hibernating: true });
  assert.equal(sentTo(harness, "w", "stop").length, 0);
  const [worker] = poolWorkers(harness, workspace);
  assert.equal(worker.state, "active");
  assert.equal(worker.stoppingAt, null);
  harness.declare("w", ["ok"], { concurrency: 1 });
  assert.deepEqual(harness.executes("w"), [executionId]);
});

test("an idle worker that leaves when it's asked is stopped without its launcher, once a poll finds it gone", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: { pid: 1 } });
  connectLaunched(harness, "w", workspace, launch);
  harness.finish("w", executionId);
  harness.advance(5_000, { hibernating: true });
  assert.equal(sentTo(harness, "w", "stop").length, 1);
  let [worker] = poolWorkers(harness, workspace);
  assert.equal(worker.stoppingAt, harness.now);
  assert.equal(worker.stoppedAt, null, "asked, not yet gone");
  harness.now += 1_000;
  harness.disconnect("w");
  harness.advance(5_000, { hibernating: true });
  const polls = calls(harness, "poll");
  assert.ok(polls.length > 0);
  harness.engine.polled(launch.worker, { status: "exited", error: null, logs: null });
  [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.deactivatedAt);
  assert.equal(worker.stoppedAt, worker.deactivatedAt);
  assert.equal(worker.error, null);
  assert.equal(worker.stopError, null);
  harness.advance(60_000, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 0, "its launcher was never asked");
});

test("a worker found to have failed is shown with what its launcher said, and not as stopped", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  calls(harness, "poll");
  harness.engine.polled(launch.worker, { status: "running" });
  // Mid-execution, so that it isn't idle.
  harness.disconnect("w");
  harness.advance(5_000);
  assert.equal(calls(harness, "poll").length, 1);
  const logs = "Essential container in task exited - OutOfMemoryError: Container killed due to memory usage - exit code 137";
  harness.engine.polled(launch.worker, { status: "exited", error: "oom_killed", logs });
  const [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.deactivatedAt);
  assert.equal(worker.error, "oom_killed");
  assert.equal(worker.logs, logs);
  assert.equal(worker.stoppingAt, null);
  assert.equal(worker.stoppedAt, null);
});

test("what a worker's launcher says it's waiting on is shown, across losing memory, until it's running", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  calls(harness, "poll");
  harness.engine.polled(launch.worker, { status: "running", detail: "Unschedulable: no nodes" });
  assert.equal(poolWorkers(harness, workspace)[0].detail, "Unschedulable: no nodes");
  harness.restart();
  assert.equal(poolWorkers(harness, workspace)[0].detail, "Unschedulable: no nodes");
  harness.advance(0);
  assert.equal(calls(harness, "poll").length, 1);
  harness.engine.polled(launch.worker, { status: "running" });
  assert.equal(poolWorkers(harness, workspace)[0].detail, null);
});

test("a stop its launcher refuses is shown, and asked for again after a while", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  harness.finish("w", executionId);
  harness.advance(35_000, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 1);
  harness.engine.stopped(launch.worker, { ok: false, error: "api_error:AccessDeniedException" });
  assert.equal(poolWorkers(harness, workspace)[0].stopError, "api_error:AccessDeniedException");
  harness.advance(29_999, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 0);
  harness.advance(1, { hibernating: true });
  assert.equal(calls(harness, "stop").length, 1);
  harness.engine.stopped(launch.worker, { ok: true });
  assert.equal(poolWorkers(harness, workspace)[0].stopError, null);
});

test("a worker whose launcher can't say how it is is given up on only after three failed polls over five minutes", () => {
  const { harness, workspace } = fleet();
  const { executionId } = harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  // Busy and connected, so it's polled every 30s and nothing else happens.
  connectLaunched(harness, "w", workspace, launch);
  const wait = () => {
    for (let i = 0; i < 2; i++) {
      harness.message("w", "record_heartbeats", [{ [executionId]: 0 }]);
      harness.advance(15_000);
    }
  };
  const answer = (result: any) => {
    assert.equal(calls(harness, "poll").length, 1, "polled");
    harness.engine.polled(launch.worker, result);
  };
  const failed = { status: "failed", reason: "request_failed" };
  answer(failed);
  wait();
  answer(failed);
  wait();
  // An answer starts the count again.
  answer({ status: "running" });
  for (let elapsed = 0; elapsed <= 300_000; elapsed += 30_000) {
    wait();
    answer(failed);
    assert.equal(poolWorkers(harness, workspace)[0].deactivatedAt, null, `${elapsed}ms in`);
  }
  wait();
  answer(failed);
  const [worker] = poolWorkers(harness, workspace);
  assert.ok(worker.deactivatedAt);
  assert.equal(worker.error, "poll_error");
});

test("work sent to a Lambda worker is capped to finish before Lambda ends it, and none is sent near the end", () => {
  const { harness, workspace, create } = pools(["lambda"]);
  create("p", { modules: ["test"], launcher: { ...LAMBDA }, maxExecutions: 3, idleTimeoutMs: 60_000 });
  const untimed = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  // As the Lambda launcher reports a function with a 60s timeout, the
  // shortest it launches with.
  harness.engine.launched(launch.worker, {
    ok: true,
    data: {},
    launchedAt: harness.now,
    expiresAt: harness.now + 60_000,
  });
  connectLaunched(harness, "w", workspace, launch);
  assert.equal(harness.executed("w", untimed)!.timeoutMs, 50_000, "what's left of it, less 10s");
  harness.timeout("w", untimed);
  harness.now += 5_000;
  const timed = harness.submit(workspace, "ok", { timeoutMs: 20_000 }).executionId as string;
  assert.equal(harness.executed("w", timed)!.timeoutMs, 20_000, "its own, where that's sooner");
  harness.finish("w", timed);
  harness.now += 25_001;
  harness.submit(workspace);
  assert.deepEqual(harness.executes("w"), [untimed, timed], "nothing new in its last 30s");
});

test("how long a Lambda pool's workers lived for is forgotten when they're replaced", () => {
  const { harness, workspace, create, request } = pools(["lambda"]);
  const waiting = (id: string) => harness.get(`workspaces/${workspace}/queue`)[id].dependencies;
  create("p", { modules: ["test"], launcher: { ...LAMBDA }, launchPolicy: "demand", idleTimeoutMs: 600_000 });
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  const lives = (ms: number) => ({ ok: true as const, data: {}, launchedAt: harness.now, expiresAt: harness.now + ms });
  harness.engine.launched(launch.worker, lives(60_000));
  connectLaunched(harness, "w", workspace, launch);
  const long = harness.submit(workspace, "ok", { timeoutMs: 300_000 }).executionId as string;
  assert.deepEqual(waiting(long), [{ type: "workers", reason: "too_long", pools: ["p"] }]);
  // The function's timeout is raised where the pool doesn't say, and the pool
  // restarted for it: what's long enough for it is launched for again.
  assert.equal(request("restart_pool", { poolName: "p" }).status, 204);
  const [again] = calls(harness, "launch");
  assert.ok(again);
  harness.engine.launched(again.worker, lives(900_000));
  connectLaunched(harness, "x", workspace, again);
  assert.deepEqual(harness.executes("x"), [long]);
});

test("a worker that fails before it's ever ready counts against its pool, and one that fails after doesn't", () => {
  // On demand, so that nothing but a backoff holds a launch back.
  const { harness, workspace } = fleet({ launchPolicy: "demand" });
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  calls(harness, "poll");
  harness.engine.polled(launch.worker, { status: "exited", error: "exit_code:2", logs: "no adapter" });
  assert.equal(calls(harness, "launch").length, 0, "backing off");
  harness.advance(4_999);
  assert.equal(calls(harness, "launch").length, 0);
  harness.advance(1);
  const [again] = calls(harness, "launch");
  assert.ok(again);

  harness.engine.launched(again.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, again);
  calls(harness, "poll");
  harness.engine.polled(again.worker, { status: "exited", error: "oom_killed", logs: null });
  harness.submit(workspace);
  assert.equal(calls(harness, "launch").length, 1, "launched for at once");
});

test("what's waiting for a worker says why none has taken it", () => {
  const { harness, workspace, create, update, request } = pools(["process"]);
  const waiting = (id: string) => harness.get(`workspaces/${workspace}/queue`)[id].dependencies;
  const gate = (reason: string, names: string[], more: Record<string, unknown> = {}) => [
    { type: "workers", reason, pools: names, ...more },
  ];
  const submit = (o: Record<string, unknown> = {}) => harness.submit(workspace, "ok", o).executionId as string;

  // Nothing hosts its module, then a pool that does, but not for what it requires.
  const plain = submit();
  const gpu = submit({ requires: { gpu: ["a100"] } });
  assert.deepEqual(waiting(plain), gate("none", []));
  create("cpu", { modules: ["test"], launcher: PROCESS, accepts: { tier: "x" }, launchPolicy: "demand" });
  assert.deepEqual(waiting(plain), gate("requires", ["cpu"]));
  update("cpu", { accepts: null, maxWorkers: 1, maxDurationMs: 60_000 });
  assert.deepEqual(waiting(gpu), gate("requires", ["cpu"]));

  // A worker's on its way for the first, and the pool may have no more.
  const [launch] = calls(harness, "launch");
  assert.deepEqual(waiting(plain), gate("starting", ["cpu"]));
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  assert.deepEqual(harness.executes("w"), [plain]);
  const second = submit();
  assert.deepEqual(waiting(second), gate("full", ["cpu"]));
  // Nor does it take work that may go on longer than it allows.
  const long = submit({ timeoutMs: 120_000 });
  assert.deepEqual(waiting(long), gate("too_long", ["cpu"]));

  // Disabled, it takes nothing: what was waiting on it is waiting on that.
  request("disable_pool", { poolName: "cpu" });
  assert.deepEqual(waiting(second), gate("disabled", ["cpu"]));
  request("enable_pool", { poolName: "cpu" });
  harness.finish("w", plain);
  assert.deepEqual(harness.executes("w"), [plain, second]);

  // One whose launches fail says what the latest was, and when it's next tried.
  // (It accepts only what asks for it, so the long one is no work of its own.)
  create("gpu", { modules: ["test"], launcher: PROCESS, accepts: { gpu: "a100" }, launchPolicy: "demand" });
  const [failed] = calls(harness, "launch");
  harness.engine.launched(failed.worker, { ok: false, error: "launch_image_not_found" });
  assert.deepEqual(
    waiting(gpu),
    gate("failing", ["gpu"], { error: "launch_image_not_found", retryAt: harness.now + 5_000 }),
  );
  assert.deepEqual(harness.get(`workspaces/${workspace}/pools`).gpu.failing, {
    failures: 1,
    error: "launch_image_not_found",
    retryAt: harness.now + 5_000,
  });
  // And once it's tried again, that a worker's starting.
  harness.advance(5_000);
  const [retried] = calls(harness, "launch");
  assert.deepEqual(waiting(gpu), gate("starting", ["gpu"]));
  harness.engine.launched(retried.worker, { ok: true, data: {} });
  connectLaunched(harness, "g", workspace, retried);
  assert.deepEqual(harness.executes("g"), [gpu]);
  assert.ok(!("failing" in harness.get(`workspaces/${workspace}/pools`).gpu));
});

test("what's waiting for a worker that was started by hand says there's none with room, and nothing while paused", () => {
  const { harness, workspace } = setup();
  const waiting = (id: string) => harness.get(`workspaces/${workspace}/queue`)[id].dependencies;
  harness.worker("a", workspace, ["ok"], { concurrency: 1 });
  const first = harness.submit(workspace).executionId as string;
  const second = harness.submit(workspace).executionId as string;
  assert.deepEqual(waiting(first), []);
  assert.deepEqual(waiting(second), [{ type: "workers", reason: "busy", pools: [] }]);
  harness.post("pause_workspace", { workspaceId: workspace });
  assert.deepEqual(waiting(second), []);
});

test("a pool's workers are replaced when what they're started with changes, and not when the rest does", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand", idleTimeoutMs: 600_000 });
  const update = (pool: Record<string, unknown>) =>
    harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool });
  const states = () => poolWorkers(harness, workspace).map((w) => [w.poolVersion, w.state]);
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  assert.deepEqual(harness.executes("w"), [first]);

  // How many there may be, and how long one's kept, apply to it as it is.
  update({ maxWorkers: 5, idleTimeoutMs: 300_000 });
  assert.deepEqual(states(), [[1, "active"]]);
  // What it hosts doesn't: it was started with the modules there were.
  update({ modules: ["test", "more"] });
  assert.deepEqual(states(), [[1, "draining"]]);
  assert.equal(sentTo(harness, "w", "stop").length, 0, "left to finish what it has");

  // It's given nothing more, and another is launched for what comes next.
  const second = harness.submit(workspace).executionId as string;
  assert.deepEqual(harness.executes("w"), [first]);
  const [replacement] = calls(harness, "launch");
  assert.deepEqual(replacement.args, ["test", "more"]);
  harness.engine.launched(replacement.worker, { ok: true, data: {} });
  connectLaunched(harness, "x", workspace, replacement);
  assert.deepEqual(harness.executes("x"), [second]);
  harness.finish("w", first);
  assert.equal(sentTo(harness, "w", "stop").length, 1, "and let go once it's done");

  // So is one with nothing to finish, at once, for a change to its launcher
  // or to what its session provides.
  harness.finish("x", second);
  update({ launcher: { env: { A: "1" } } });
  assert.equal(sentTo(harness, "x", "stop").length, 1);
  assert.deepEqual(
    harness.sql
      .all<{ reason: string }>("SELECT reason FROM worker_states ORDER BY worker_id, version")
      .map((row) => row.reason),
    ["replaced", "replaced"],
  );
});

test("a pool's workers are replaced when it's restarted, for what's changed where it can't see", () => {
  const { harness, workspace } = fleet({ idleTimeoutMs: 600_000 });
  const restart = (poolName: string) =>
    harness.request("restart_pool", { workspaceId: workspace, poolName });
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  // One that's still starting, too, for work the first has no room for: a
  // pool that launches one at a time leaves ten seconds between them.
  harness.submit(workspace);
  harness.advance(10_000);
  const [starting] = calls(harness, "launch");
  harness.engine.launched(starting.worker, { ok: true, data: {} });

  assert.deepEqual(restart("nope"), { status: 404, body: { error: "not_found" } });
  assert.equal(restart("p").status, 204);
  // That one's stopped, through its launcher, having nothing to finish.
  assert.deepEqual(
    calls(harness, "stop").map((c) => c.worker),
    [starting.worker],
  );
  // And what's waiting is launched for afresh, rather than left for it, and
  // at once: this one's in place of those, not one more so soon after them.
  assert.equal(calls(harness, "launch").length, 1);
  assert.equal(sentTo(harness, "w", "stop").length, 0);
  harness.finish("w", first);
  assert.equal(sentTo(harness, "w", "stop").length, 1);
  assert.deepEqual(
    poolWorkers(harness, workspace).map((w) => w.poolVersion),
    [1, 1, 1],
    "the pool is as it was",
  );
});

test("a replaced worker's failure says nothing of the pool in its place, and it can't be undrained", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand", idleTimeoutMs: 600_000 });
  const update = (pool: Record<string, unknown>) =>
    harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool });
  const failing = () => harness.get(`workspaces/${workspace}/pools`).p.failing;
  const first = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  calls(harness, "poll");

  // Put right while the worker launched as it was is still starting, which
  // then fails as it would have.
  update({ launcher: { env: { A: "1" } } });
  assert.deepEqual(
    calls(harness, "stop").map((c) => c.worker),
    [launch.worker],
  );
  const [replacement] = calls(harness, "launch");
  harness.engine.polled(launch.worker, { status: "exited", error: "exit_code:2", logs: null });
  assert.equal(failing(), undefined);

  // Nor is one that's busy as the pool's restarted put back into service.
  harness.engine.launched(replacement.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, replacement);
  assert.deepEqual(harness.executes("w"), [first]);
  assert.equal(harness.request("restart_pool", { workspaceId: workspace, poolName: "p" }).status, 204);
  const workers: Record<string, { state: string }> = harness.get(`workspaces/${workspace}/pools/p`).workers;
  const [workerId] = Object.entries(workers).find(([, w]) => w.state === "draining")!;
  assert.deepEqual(harness.request("undrain_worker", { workspaceId: workspace, workerId }), {
    status: 409,
    body: { error: "retired", details: { message: "The worker was launched from the pool as it no longer is" } },
  });
  // Which holds once the engine has started again.
  harness.restart();
  assert.equal(harness.request("undrain_worker", { workspaceId: workspace, workerId }).status, 409);
});

test("a draining worker with work to finish doesn't count towards its pool's limit, so can't hold up what it's waiting on", () => {
  const { harness, workspace } = fleet({ maxWorkers: 1, idleTimeoutMs: 600_000 });
  const waiting = (id: string) => harness.get(`workspaces/${workspace}/queue`)[id].dependencies;
  const full = [{ type: "workers", reason: "full", pools: ["p"] }];
  const parent = harness.submit(workspace).executionId as string;
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch, { concurrency: 2 });
  assert.deepEqual(harness.executes("w"), [parent]);

  // Replaced while it's running something, it's given nothing more: not even
  // what that's waiting on, which would otherwise never run.
  assert.equal(harness.request("restart_pool", { workspaceId: workspace, poolName: "p" }).status, 204);
  const child = harness.submit(workspace).executionId as string;
  assert.deepEqual(harness.executes("w"), [parent]);
  const [replacement] = calls(harness, "launch");
  assert.ok(replacement, "launched for, though the pool has a worker still");
  harness.engine.launched(replacement.worker, { ok: true, data: {} });
  connectLaunched(harness, "x", workspace, replacement);
  assert.deepEqual(harness.executes("x"), [child]);

  // The one in its place is in service, and is all the pool may have.
  const more = harness.submit(workspace).executionId as string;
  harness.advance(10_000);
  assert.equal(calls(harness, "launch").length, 0);
  assert.deepEqual(waiting(more), full);
  // Drained by hand, it's as the first is, and another is launched.
  assert.equal(
    harness.request("drain_worker", { workspaceId: workspace, poolName: "p", workerId: replacement.worker }).status,
    204,
  );
  const [third] = calls(harness, "launch");
  assert.ok(third);
  harness.engine.launched(third.worker, { ok: true, data: {} });
  connectLaunched(harness, "y", workspace, third);
  assert.deepEqual(harness.executes("y"), [more]);

  // One with nothing left to finish is on its way out, and counts until it's
  // gone: it's holding nothing up, and is still there.
  harness.finish("y", more);
  harness.finish("x", child);
  harness.finish("w", parent);
  assert.equal(sentTo(harness, "w", "stop").length, 1);
  assert.equal(sentTo(harness, "x", "stop").length, 1);
  assert.equal(
    harness.request("drain_worker", { workspaceId: workspace, poolName: "p", workerId: third.worker }).status,
    204,
  );
  const last = harness.submit(workspace).executionId as string;
  assert.equal(calls(harness, "launch").length, 0);
  assert.deepEqual(waiting(last), full);
});

test("a pool holds off launching for a target its workers come up without, for longer each time, and for that alone", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand", idleTimeoutMs: 600_000 });
  const waiting = (id: string) => harness.get(`workspaces/${workspace}/queue`)[id].dependencies;
  const undeclared = (retryAt: number) => [{ type: "workers", reason: "undeclared", pools: ["p"], retryAt }];
  const land = (conn: string, targets = ["ok"]) => {
    const [launch] = calls(harness, "launch");
    assert.ok(launch, `a launch for ${conn}`);
    harness.engine.launched(launch.worker, { ok: true, data: {} });
    connectLaunched(harness, conn, workspace, launch, { targets });
  };

  // The pool hosts the module, so it launches for a workflow in it, which the
  // worker turns out not to have. Another isn't launched straight away.
  const gone = harness.submit(workspace, "gone").executionId as string;
  land("a");
  assert.deepEqual(harness.executes("a"), []);
  assert.deepEqual(waiting(gone), undeclared(harness.now + 5_000));
  harness.advance(4_999);
  assert.equal(calls(harness, "launch").length, 0);
  harness.advance(1);
  land("b");
  assert.deepEqual(waiting(gone), undeclared(harness.now + 10_000), "twice as long the next time");

  // What its workers do have isn't held up: they take it, and more are
  // launched for it as ever, which says nothing new about what's missing.
  const held = harness.now + 10_000;
  const first = harness.submit(workspace).executionId as string;
  const second = harness.submit(workspace).executionId as string;
  assert.deepEqual([...harness.executes("a"), ...harness.executes("b")].sort(), [first, second].sort());
  harness.submit(workspace);
  land("c");
  assert.deepEqual(waiting(gone), undeclared(held));

  // A worker that has it is the end of that.
  harness.advance(10_000);
  land("d", ["ok", "gone"]);
  assert.deepEqual(harness.executes("d"), [gone]);
  const again = harness.submit(workspace, "gone").executionId as string;
  land("e");
  assert.deepEqual(waiting(again), undeclared(harness.now + 5_000), "from the start");

  // And a pool that's changed may have been put right, so is tried at once.
  harness.post("update_pool", { workspaceId: workspace, poolName: "p", pool: { launcher: { env: { A: "1" } } } });
  assert.equal(calls(harness, "launch").length, 1);
  assert.deepEqual(waiting(again), [{ type: "workers", reason: "starting", pools: ["p"] }]);
});

test("a pool that's changed or enabled is tried again at once, whatever it had failed at", () => {
  const { harness, workspace } = fleet({ launchPolicy: "demand" });
  const request = (name: string, body: Record<string, unknown>) =>
    harness.post(name, { workspaceId: workspace, poolName: "p", ...body });
  // Fails three times, so that it's backing off for 20 seconds.
  const fail = ([launch] = calls(harness, "launch")) =>
    harness.engine.launched(launch.worker, { ok: false, error: "launch_image_not_found" });
  harness.submit(workspace);
  fail();
  harness.advance(5_000);
  fail();
  harness.advance(10_000);
  fail();
  harness.advance(19_999);
  assert.equal(calls(harness, "launch").length, 0, "backing off");

  // A change that leaves it as it was is no reason to think it's been put right.
  request("update_pool", { pool: { modules: ["test"] } });
  assert.equal(calls(harness, "launch").length, 0);
  request("update_pool", { pool: { launcher: { directory: "/srv" } } });
  const retried = calls(harness, "launch");
  assert.equal(retried.length, 1, "launched for at once");

  fail(retried);
  harness.advance(4_999);
  assert.equal(calls(harness, "launch").length, 0, "and backing off afresh, from the start");
  request("disable_pool", {});
  request("enable_pool", {});
  assert.equal(calls(harness, "launch").length, 1);
});

test("a pool that launches one worker at a time is tried at once when it's changed, however lately it launched one", () => {
  const { harness, workspace } = fleet();
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  calls(harness, "poll");
  harness.engine.polled(launch.worker, { status: "exited", error: "exit_code:1", logs: null });
  harness.advance(5_000);
  assert.equal(calls(harness, "launch").length, 0, "ten seconds from its last, though its backoff is over");
  harness.post("update_pool", {
    workspaceId: workspace,
    poolName: "p",
    pool: { launcher: { directory: "/srv" } },
  });
  assert.equal(calls(harness, "launch").length, 1);
});

// Versions

test("a pool's versions say how each came about and what it changed, a page at a time", () => {
  const { harness, create, update, request } = pools();
  create("p", { modules: ["test"], launcher: { type: "process", directory: "/one", env: { A: "1" } }, maxWorkers: 2 });
  harness.advance(1_000);
  update("p", { launcher: { directory: "/two", env: { B: "2" } }, maxWorkers: null });
  harness.advance(1_000);
  request("disable_pool", { poolName: "p" });
  request("enable_pool", { poolName: "p" });
  update("p", { maxWorkers: 3 });
  const versions = (o: Record<string, unknown> = {}) =>
    request("get_pool_versions", { poolName: "p", ...o }).body.versions as any[];

  const changed = [
    { path: "launcher.directory", before: "/one", after: "/two" },
    { path: "launcher.env.B", before: null, after: "2" },
    { path: "maxWorkers", before: 2, after: null },
  ];
  // Being enabled or disabled isn't a version: it's told of with the version
  // the pool was at, newest first.
  assert.deepEqual(
    versions().map((v) => [v.version, v.change, v.changes, v.states.map((s: any) => s.state)]),
    [
      [3, "updated", [{ path: "maxWorkers", before: null, after: 3 }], []],
      [2, "updated", changed, ["active", "disabled"]],
      [1, "created", [], []],
    ],
  );
  // Each with the pool as it then was, and when it was made (and by whom,
  // which is nobody in particular with authentication off), but not whether
  // it was disabled.
  const [, second, first] = versions();
  assert.deepEqual(first.pool, {
    modules: ["test"],
    provides: {},
    accepts: {},
    launcher: { type: "process", directory: "/one", env: { A: "1" } },
    version: 1,
    maxWorkers: 2,
  });
  assert.deepEqual(second.pool.launcher, { type: "process", directory: "/two", env: { A: "1", B: "2" } });
  assert.equal(second.createdAt - first.createdAt, 1_000);
  assert.deepEqual(second.states[1], { state: "disabled", createdAt: second.createdAt + 1_000, createdBy: null });
  assert.equal(first.createdBy, null);
  assert.equal(first.restoredFrom, null);

  // Newest first, below a version if one's given, and compared with the one
  // before whether or not that's on the page.
  assert.deepEqual(versions({ limit: 2 }).map((v) => v.version), [3, 2]);
  assert.deepEqual(
    versions({ limit: 1, before: 3 }).map((v) => [v.version, v.changes, v.states.length]),
    [[2, changed, 2]],
  );
  assert.deepEqual(versions({ before: 1 }), []);
  assert.deepEqual(request("get_pool_versions", { poolName: "nope" }), {
    status: 404,
    body: { error: "not_found" },
  });
});

test("the versions that only enabled or disabled a pool become the times it was, with what referred to them moved to the version before", () => {
  const sql = new NodeSql(":memory:");
  // As it was when being enabled or disabled was a version.
  const at = migrations.findIndex((migration) => migration.includes("CREATE TABLE pool_states"));
  migrate(sql, migrations.slice(0, at));
  sql.run("INSERT INTO workspaces (id, external_id, name, base_id, created_at) VALUES (1, 'W1', '#W1', NULL, 0)");
  const version = (
    name: string,
    version: number,
    definition: string | null,
    disabled: number,
    restored: number | null = null,
  ) => {
    sql.run("INSERT INTO pools (workspace_id, name, created_at) VALUES (1, ?, 0) ON CONFLICT DO NOTHING", name);
    sql.run(
      `INSERT INTO pool_versions (workspace_id, name, version, definition, disabled, created_at, created_by, restored)
       VALUES (1, ?, ?, ?, ?, ?, ?, ?)`,
      name,
      version,
      definition,
      disabled,
      version * 10,
      `by${version}`,
      restored,
    );
  };
  version("p", 1, "A", 0);
  version("p", 2, "A", 1);
  version("p", 3, "B", 1);
  version("p", 4, "B", 0);
  version("p", 5, "B", 1);
  version("p", 6, "A", 1, 2);
  version("p", 7, null, 0);
  version("q", 1, "A", 0);
  version("q", 2, "A", 1);
  // Restored once deleted, as enabled, where it had been disabled.
  version("r", 1, "A", 0);
  version("r", 2, "A", 1);
  version("r", 3, null, 0);
  version("r", 4, "A", 0, 1);
  // Made again once deleted, and disabled when it first was (as from before
  // configuration was kept as history).
  version("s", 1, "A", 1);
  version("s", 2, null, 0);
  version("s", 3, "B", 0);
  const worker = (id: number, poolVersion: number) =>
    sql.run(
      `INSERT INTO workers (id, external_id, workspace_id, pool, pool_version, created_at)
       VALUES (?, ?, 1, 'p', ?, 0)`,
      id,
      `w${id}`,
      poolVersion,
    );
  worker(1, 4);
  worker(2, 6);
  migrate(sql, migrations);

  const rows = <T>(query: string) => sql.all<T>(query).map((row) => ({ ...row }));
  assert.deepEqual(rows("SELECT name, version, definition, restored FROM pool_versions ORDER BY name, version"), [
    { name: "p", version: 1, definition: "A", restored: null },
    { name: "p", version: 3, definition: "B", restored: null },
    { name: "p", version: 6, definition: "A", restored: 1 },
    { name: "p", version: 7, definition: null, restored: null },
    { name: "q", version: 1, definition: "A", restored: null },
    { name: "r", version: 1, definition: "A", restored: null },
    { name: "r", version: 3, definition: null, restored: null },
    { name: "r", version: 4, definition: "A", restored: 1 },
    { name: "s", version: 1, definition: "A", restored: null },
    { name: "s", version: 2, definition: null, restored: null },
    { name: "s", version: 3, definition: "B", restored: null },
  ]);
  // What was only being enabled or disabled, and a first version that was
  // disabled, so that the latest since each was last deleted is still how it
  // was: p and q disabled, r and s enabled, as each is made again.
  assert.deepEqual(rows("SELECT name, pool_version, state, created_at, created_by FROM pool_states ORDER BY id"), [
    { name: "p", pool_version: 1, state: 1, created_at: 20, created_by: "by2" },
    { name: "p", pool_version: 3, state: 0, created_at: 40, created_by: "by4" },
    { name: "p", pool_version: 3, state: 1, created_at: 50, created_by: "by5" },
    { name: "q", pool_version: 1, state: 1, created_at: 20, created_by: "by2" },
    { name: "r", pool_version: 1, state: 1, created_at: 20, created_by: "by2" },
    { name: "s", pool_version: 1, state: 1, created_at: 10, created_by: "by1" },
  ]);
  assert.deepEqual(rows("SELECT id, pool_version FROM workers ORDER BY id"), [
    { id: 1, pool_version: 3 },
    { id: 2, pool_version: 6 },
  ]);
});

test("a pool is put back to how it was at a version, as a new version, saved as any other is", () => {
  const { harness, workspace, create, update, request } = pools();
  const pool = () => harness.get(`workspaces/${workspace}/pools`).p;
  const restore = (version: number, o: Record<string, unknown> = {}) =>
    request("restore_pool", { poolName: "p", version, ...o });
  const latest = () => request("get_pool_versions", { poolName: "p", limit: 1 }).body.versions[0];
  create("p", { modules: ["test"], launcher: { type: "process", directory: "/one" }, maxWorkers: 2 });
  update("p", { launcher: { directory: "/two" }, maxWorkers: null });
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);

  // Its workers are replaced, as they were started with something else, and
  // the version says where it came from.
  assert.deepEqual(restore(1), { status: 200, body: { version: 3, changed: true } });
  assert.equal(pool().launcher.directory, "/one");
  assert.equal(pool().maxWorkers, 2);
  assert.deepEqual(poolWorkers(harness, workspace).map((w) => w.state), ["draining"]);
  const restored = latest();
  assert.deepEqual([restored.version, restored.change, restored.restoredFrom], [3, "restored", 1]);
  assert.deepEqual(restored.changes, [
    { path: "launcher.directory", before: "/two", after: "/one" },
    { path: "maxWorkers", before: null, after: 2 },
  ]);
  // To how it already is, there's nothing to do.
  assert.deepEqual(restore(1), { status: 200, body: { version: 3, changed: false } });
  assert.deepEqual(restore(3), { status: 200, body: { version: 3, changed: false } });
  assert.deepEqual(restore(9), { status: 404, body: { error: "not_found" } });

  // Its launcher is asked first, as it would launch something else.
  harness.checker = () => ({ ok: false, error: "launch_process_failed", detail: "There's no directory /two" });
  const refused = restore(2);
  assert.equal(refused.status, 422);
  assert.equal(refused.body.error, "check_failed");
  assert.equal(pool().version, 3);
  assert.deepEqual(restore(2, { check: false }), { status: 200, body: { version: 4, changed: true } });
  harness.checker = () => ({ ok: true });

  // Disabled, it stays so, and isn't asked about.
  request("disable_pool", { poolName: "p" });
  const asked = harness.checks.length;
  assert.deepEqual(restore(1).body, { version: 5, changed: true });
  assert.equal(pool().state, "disabled");
  assert.equal(harness.checks.length, asked);

  // Deleted, its versions are still there, and it's made again from one of
  // them, though not from the one that deleted it. It's made again enabled,
  // whatever it was, so it's asked about.
  update("p", null);
  assert.equal(pool(), undefined);
  assert.deepEqual([latest().version, latest().change, latest().pool], [6, "deleted", null]);
  assert.deepEqual(restore(6), { status: 409, body: { error: "version_deleted" } });
  assert.deepEqual(restore(2).body, { version: 7, changed: true });
  assert.equal(pool().launcher.directory, "/two");
  assert.equal(pool().state, "active");
  assert.equal(harness.checks.length, asked + 1);
  assert.equal(latest().change, "restored");

  // As is one created with its name.
  request("disable_pool", { poolName: "p" });
  update("p", null);
  create("p", { modules: ["test"], launcher: { type: "process", directory: "/one" } });
  assert.equal(pool().state, "active");
});

test("a pool isn't put back to a version that names a secret that's gone", () => {
  const { harness, workspace, create, update, request } = pools();
  harness.post("set_secrets", { values: { key: "v" }, workspaces: ["*"] });
  create("p", { modules: ["test"], launcher: { ...PROCESS, envSecrets: { KEY: "key" } } });
  update("p", { launcher: { envSecrets: null } });
  harness.post("delete_secret", { name: "key", workspaces: ["*"] });
  assert.deepEqual(request("restore_pool", { poolName: "p", version: 1 }), {
    status: 400,
    body: { error: "secrets_not_found", details: { secrets: ["key"] } },
  });
  assert.equal(harness.get(`workspaces/${workspace}/pools`).p.version, 2);
});

test("a pool is made from another, as it is or as it was at a version, with changes on top", () => {
  const { harness, workspace, create, update, request } = pools(["process", "docker"]);
  const shown = () => harness.get(`workspaces/${workspace}/pools`);
  const copy = (poolName: string, from: unknown, pool?: unknown) =>
    request("create_pool", { poolName, from, ...(pool === undefined ? {} : { pool }) });
  create("p", { modules: ["test"], launcher: { type: "process", directory: "/one", env: { A: "1" } }, maxWorkers: 2 });
  update("p", { launcher: { directory: "/two" } });

  assert.equal(copy("same", { poolName: "p" }).status, 204);
  assert.deepEqual(
    [shown().same.launcher, shown().same.maxWorkers, shown().same.version],
    [{ type: "process", directory: "/two", env: { A: "1" } }, 2, 1],
  );
  // The changes are applied as an update's are: a variable beside the rest,
  // and a setting unset.
  const patch = { launcher: { env: { B: "2" } }, maxWorkers: null, modules: ["other"] };
  assert.equal(copy("old", { poolName: "p", version: 1 }, patch).status, 204);
  assert.deepEqual(shown().old, {
    modules: ["other"],
    provides: {},
    accepts: {},
    launcher: { type: "process", directory: "/one", env: { A: "1", B: "2" } },
    state: "active",
    version: 1,
  });
  // From one that's been deleted, by a version it had.
  update("p", null);
  assert.equal(copy("back", { poolName: "p", version: 2 }).status, 204);
  assert.equal(shown().back.launcher.directory, "/two");

  // Checked as any new pool is, and refused as one.
  harness.checker = () => ({ ok: false, error: "launch_process_failed" });
  assert.equal(copy("unchecked", { poolName: "same" }).status, 422);
  harness.checker = () => ({ ok: true });
  assert.deepEqual(copy("same", { poolName: "old" }), { status: 409, body: { error: "already_exists" } });
  assert.deepEqual(copy("x", { poolName: "p" }), {
    status: 404,
    body: { error: "not_found", details: { from: "not_found" } },
  });
  assert.deepEqual(copy("x", { poolName: "p", version: 3 }), {
    status: 409,
    body: { error: "version_deleted" },
  });
  assert.deepEqual(copy("x", { poolName: "old" }, { launcher: { type: "docker" } }), {
    status: 409,
    body: { error: "type_change" },
  });
  assert.deepEqual(copy("x", { poolName: "old" }, { maxWorkers: 0 }).body.details, {
    "pool.maxWorkers": "invalid",
  });
  for (const from of ["old", { poolName: "!" }, { poolName: "old", version: "1" }]) {
    assert.deepEqual(copy("x", from).body, { error: "bad_request", details: { from: "invalid" } });
  }
});

// Checking

test("a pool is checked by its launcher with what a launch would be, less a session, afresh each time, and launches nothing", () => {
  const { harness, workspace, create, request } = pools();
  create("p", { modules: ["test"], launcher: { ...PROCESS, env: { A: "1" } } });
  harness.checks = [];
  harness.checker = () => ({ ok: true, detail: "Runs the CLI in /tmp" });
  assert.deepEqual(request("check_pool", { poolName: "p" }), {
    status: 200,
    body: { ok: true, error: null, detail: "Runs the CLI in /tmp", warnings: [] },
  });
  const [need] = harness.checks;
  assert.equal(need!.pool, "p");
  assert.deepEqual(need!.launcher, {
    ...PROCESS,
    env: { A: "1" },
    subject: "workspace:default:pool:p",
  });
  assert.deepEqual(need!.args, ["test"]);
  assert.equal(need!.env["A"], "1");
  assert.equal(need!.env["COFLUX_HOST"], "localhost:7777");
  assert.ok(!("COFLUX_SESSION" in need!.env), "nothing to connect with");
  harness.checker = () => ({ ok: false, error: "launch_process_failed", detail: "There's no directory /tmp" });
  assert.deepEqual(request("check_pool", { poolName: "p" }).body, {
    ok: false,
    error: "launch_process_failed",
    detail: "There's no directory /tmp",
    warnings: [],
  });
  assert.equal(harness.checks.length, 2, "asked again");
  assert.deepEqual(harness.launcherCalls, []);
  assert.deepEqual(harness.get(`workspaces/${workspace}/pools/p`).workers, {});
});

test("a save that would have a pool launch something else is refused if its launcher says it wouldn't, with nothing changed", () => {
  const { harness, workspace, create, update, request } = pools();
  const pool = () => harness.get(`workspaces/${workspace}/pools`).p;
  const wont = { ok: false as const, error: "launch_process_failed", detail: "There's no directory /nope" };
  const refused = {
    status: 422,
    body: { error: "check_failed", details: { pools: { p: { error: wont.error, detail: wont.detail } } } },
  };
  const definition = { modules: ["test"], launcher: { type: "process", directory: "/nope" } };

  // A new pool, which is saved all the same if it's said not to be checked.
  harness.checker = () => wont;
  assert.deepEqual(create("p", definition), refused);
  assert.equal(pool(), undefined);
  assert.equal(harness.checks.length, 1);
  assert.equal(request("create_pool", { poolName: "p", pool: definition, check: false }).status, 204);
  assert.equal(harness.checks.length, 1, "not asked");

  // A change to what its workers are started with: it's asked about as it
  // would be left, and refused with the pool and its worker as they were.
  harness.submit(workspace);
  const [launch] = calls(harness, "launch");
  harness.engine.launched(launch.worker, { ok: true, data: {} });
  connectLaunched(harness, "w", workspace, launch);
  assert.deepEqual(update("p", { launcher: { directory: "/gone" } }), refused);
  assert.equal(harness.checks.at(-1)!.launcher["directory"], "/gone");
  assert.equal(pool().launcher.directory, "/nope");
  assert.equal(pool().version, 1);
  assert.deepEqual(poolWorkers(harness, workspace).map((w) => w.state), ["active"]);
  // The rest of it isn't something a launcher has a say in.
  assert.equal(update("p", { maxWorkers: 3 }).status, 204);
  assert.equal(harness.checks.length, 2, "not asked");

  // Disabled, it launches nothing, so it's saved as it's given, and asked
  // about when it's enabled: refused, it stays disabled.
  assert.equal(request("disable_pool", { poolName: "p" }).status, 204);
  assert.equal(update("p", { launcher: { directory: "/gone" } }).status, 204);
  assert.equal(harness.checks.length, 2, "not asked");
  assert.deepEqual(request("enable_pool", { poolName: "p" }), refused);
  assert.equal(pool().state, "disabled");
  harness.checker = () => ({ ok: true });
  assert.equal(request("enable_pool", { poolName: "p" }).status, 204);
  assert.equal(pool().state, "active");
  assert.equal(request("enable_pool", { poolName: "p" }).status, 204);
  assert.equal(harness.checks.length, 4, "nor when there's nothing to enable");

  // A launcher that can't be asked, or that the host didn't ask, doesn't hold
  // a save up: it's made, and says that it wasn't checked.
  harness.checker = () => ({ ok: false, error: "launch_request_failed", detail: "No reply" });
  assert.deepEqual(update("p", { launcher: { directory: "/a" } }), {
    status: 200,
    body: {
      warnings: [{ pool: "p", code: "check_unavailable", error: "launch_request_failed", detail: "No reply" }],
    },
  });
  harness.checker = () => null;
  assert.deepEqual(update("p", { launcher: { directory: "/b" } }), {
    status: 200,
    body: { warnings: [{ pool: "p", code: "check_unavailable" }] },
  });
  assert.equal(pool().launcher.directory, "/b");
});

test("finding what a save needs checked makes none of it", () => {
  const { harness, workspace, create, request } = pools();
  const at = (directory: string) => ({ modules: ["test"], launcher: { type: "process", directory } });
  create("p", at("/p"));
  create("bare", { modules: ["test"] });
  // (Versions, and the times a pool's been enabled or disabled.)
  const versions = () =>
    harness.sql.get<{ n: number }>(
      "SELECT (SELECT COUNT(*) FROM pool_versions) + (SELECT COUNT(*) FROM pool_states) AS n",
    )!.n;
  const before = versions();
  const saves: [string, Record<string, unknown>][] = [
    ["create_pool", { poolName: "new", pool: at("/new") }],
    ["create_pool", { poolName: "plain", pool: { modules: ["test"] } }],
    ["update_pool", { poolName: "p", pool: { maxWorkers: 2 } }],
    ["update_pool", { poolName: "p", pool: { launcher: { directory: "/q" } } }],
    ["update_pool", { poolName: "p", pool: null }],
    ["disable_pool", { poolName: "p" }],
    ["update_pools", { pools: { other: at("/other") } }],
  ];
  for (const [name, body] of saves) {
    harness.engine.prefetch({
      method: "POST",
      path: `/api/${name}`,
      query: {},
      headers: {},
      body: JSON.stringify({ workspaceId: workspace, ...body }),
    });
    assert.equal(versions(), before, name);
  }
  // As each then is, when it's made.
  assert.equal(request("update_pool", { poolName: "p", pool: { maxWorkers: 2 } }).status, 204);
  assert.equal(request("disable_pool", { poolName: "p" }).status, 204);
  assert.equal(request("update_pool", { poolName: "p", pool: null }).status, 204);
  assert.equal(request("create_pool", { poolName: "plain", pool: { modules: ["test"] } }).status, 204);
  assert.equal(versions(), before + 4);
});

test("pools replaced together are each asked about, and none is saved if one wouldn't launch", () => {
  const { harness, workspace, create, request } = pools();
  const shown = () => harness.get(`workspaces/${workspace}/pools`);
  const at = (directory: string) => ({ modules: ["test"], launcher: { type: "process", directory } });
  create("kept", at("/kept"));
  create("changed", at("/before"));
  create("off", at("/before"));
  create("dropped", at("/dropped"));
  request("disable_pool", { poolName: "off" });
  harness.checks = [];

  const replace = () =>
    request("update_pools", {
      pools: { kept: at("/kept"), changed: at("/after"), off: at("/after"), added: at("/added") },
    });
  harness.checker = (need) =>
    need.pool === "added" ? { ok: false, error: "launch_process_failed", detail: "There's no directory /added" } : { ok: true };
  assert.deepEqual(replace(), {
    status: 422,
    body: {
      error: "check_failed",
      details: { pools: { added: { error: "launch_process_failed", detail: "There's no directory /added" } } },
    },
  });
  // Only what would launch something else: not the one that's unchanged, nor
  // the one that's disabled.
  assert.deepEqual(harness.checks.map((need) => need.pool).sort(), ["added", "changed"]);
  assert.deepEqual(Object.keys(shown()).sort(), ["changed", "dropped", "kept", "off"]);
  assert.equal(shown().changed.launcher.directory, "/before");

  harness.checker = () => ({ ok: true });
  assert.equal(replace().status, 204);
  assert.deepEqual(Object.keys(shown()).sort(), ["added", "changed", "kept", "off"]);
  assert.equal(shown().off.launcher.directory, "/after");
});

test("a pool that can't be launched for is said to be without asking its launcher, and one the host doesn't check is unavailable", () => {
  const { harness, create, request } = pools();
  create("bare", { modules: ["test"] });
  assert.deepEqual(request("check_pool", { poolName: "bare" }).body, {
    ok: false,
    error: "launch_no_launcher",
    detail: null,
    warnings: [],
  });
  assert.deepEqual(harness.checks, []);
  assert.deepEqual(request("check_pool", { poolName: "nope" }), { status: 404, body: { error: "not_found" } });
  create("p", { modules: ["test"], launcher: PROCESS });
  harness.checker = () => null;
  const unanswered = request("check_pool", { poolName: "p" });
  assert.equal(unanswered.status, 503);
  assert.equal(unanswered.body.error, "unavailable");
});

test("a check warns of a disabled pool, and of remote workers told to connect to the engine's own machine", () => {
  const { create, request } = pools(["process", "ecs"]);
  const ecs = { type: "ecs", cluster: "c", taskDefinition: "t", region: "eu-west-1" };
  create("remote", { modules: ["test"], launcher: ecs });
  assert.deepEqual(request("check_pool", { poolName: "remote" }).body.warnings, [
    { code: "engine_host_local", detail: "localhost:7777" },
  ]);
  create("reachable", { modules: ["test"], launcher: { ...ecs, engineHost: "engine.example.com" } });
  assert.deepEqual(request("check_pool", { poolName: "reachable" }).body.warnings, []);
  create("local", { modules: ["test"], launcher: PROCESS });
  request("disable_pool", { poolName: "local" });
  assert.deepEqual(request("check_pool", { poolName: "local" }).body.warnings, [{ code: "pool_disabled" }]);
});

test("a check's result isn't used once it's old", () => {
  const { harness, workspace, create } = pools();
  const at = (directory: string) => ({ modules: ["test"], launcher: { ...PROCESS, directory } });
  const save = (directory: string) => ({
    method: "POST",
    path: "/api/update_pool",
    query: {},
    headers: {},
    body: JSON.stringify({ workspaceId: workspace, poolName: "p", pool: at(directory) }),
  });
  create("p", at("/one"));
  // Two of the same save at once: the second has nothing to change by the time
  // it's made, so its result is left.
  const { engine } = harness;
  const needs = [engine.prefetch(save("/two")), engine.prefetch(save("/two"))];
  for (const [need] of needs) {
    assert.ok(need?.type === "check");
    engine.checked(need.key, { ok: true });
    assert.equal(engine.http(save("/two")).status, 204);
  }
  assert.equal(harness.http(save("/three")).status, 204);
  harness.now += 60_001;
  harness.checker = () => ({ ok: false, error: "launch_process_failed" });
  assert.equal(harness.http(save("/two")).status, 422);
});

test("a pool saved with its AWS credentials named as they used to be isn't launched for with the engine's own", () => {
  const { harness, workspace, request, create } = pools(["ecs"]);
  create("p", {
    modules: ["test"],
    launcher: { type: "ecs", cluster: "c", taskDefinition: "t", region: "eu-west-1" },
  });
  harness.sql.run(
    "UPDATE pool_versions SET definition = json_set(definition, '$.launcher.credentialsSecret', 'aws')",
  );
  harness.restart();
  harness.submit(workspace);
  assert.deepEqual(calls(harness, "launch"), []);
  assert.equal(poolWorkers(harness, workspace)[0].startError, "launch_credentials_unsupported");
  assert.equal(request("check_pool", { poolName: "p" }).body.error, "launch_credentials_unsupported");
});
