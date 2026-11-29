// What tests in more than one file start from, and what they read of it.
// Anything that only one file needs stays in that file.

import assert from "node:assert/strict";
import { type EngineConfig, sha256 } from "@coflux/core";
import { Harness, setup } from "./harness.ts";

// A parent, with a worker able to run it and two things at once.
export function parent(harness: Harness, workspace: string, targets = ["ok", "child"]) {
  harness.worker("a", workspace, targets);
  harness.message("a", "declare_targets", [{ test: { workflow: targets } }, 0]);
  return harness.submit(workspace).executionId as string;
}

export const CACHE = { params: true, max_age_ms: null, namespace: null, version: null };

// How many attempts there have been at an execution's step.
export const attempts = (harness: Harness, execution: string) => {
  const [run, step] = execution.split(":");
  return harness.sql.get<{ count: number }>(
    `SELECT count(*) AS count FROM executions e JOIN runs r ON r.id = e.run_id
     WHERE r.external_id = ? AND e.step = ?`,
    run!,
    Number(step),
  )!.count;
};

// What the queue shows holding back each execution, by type.
export function gates(harness: Harness, workspace: string, type: string) {
  const queue = harness.get(`workspaces/${workspace}/queue`);
  return Object.fromEntries(
    Object.entries(queue as Record<string, any>)
      .map(([id, entry]) => [id, entry.dependencies.filter((d: any) => d.type === type)])
      .filter(([, found]) => found.length > 0),
  );
}

export const sentTo = (harness: Harness, conn: string, command: string) =>
  harness.sent.filter(
    (s) => s.conn === conn && s.frame[0] === 1 && s.frame[1].command === command,
  );

// Streams

// A producer and a consumer, running side by side on one worker.
export function streaming(harness: Harness, workspace: string, buffer: number | null = null) {
  harness.worker("a", workspace, ["producer", "consumer"]);
  const producer = harness.submit(workspace, "producer").executionId as string;
  const consumer = harness.submit(workspace, "consumer").executionId as string;
  harness.call("a", 1, "stream_register", [producer, 0, buffer]);
  const stream = harness.reply("a", 1)[2].id as string;
  return { producer, consumer, stream };
}

export function commands(harness: Harness, command: string): any[][] {
  return harness.sent
    .filter((s) => s.frame[0] === 1 && s.frame[1].command === command)
    .map((s) => s.frame[1].params);
}

// What a subscription has been sent, by sequence, and how it was closed.
export function received(harness: Harness, subscription: number) {
  const items = commands(harness, "stream_items")
    .filter((params) => params[1] === subscription)
    .flatMap((params) => params[2].map(([sequence]: [number]) => sequence));
  const closed = commands(harness, "stream_closed").filter((params) => params[1] === subscription);
  return { items, closed };
}

// Cold storage

export function coldSetup(extra: Partial<EngineConfig> = {}) {
  return setup({ superTokenHash: sha256("super-token"), ...extra });
}

const HISTORY = [
  "steps",
  "executions",
  "execution_dependencies",
  "execution_waits",
  "inputs",
  "streams",
  "stream_items",
  "stream_subscriptions",
];

// How many rows of a run's history are hot.
export function historyRows(harness: Harness, run: string): number {
  const { id } = harness.sql.get<{ id: number }>("SELECT id FROM runs WHERE external_id = ?", run)!;
  return HISTORY.reduce(
    (total, table) =>
      total +
      harness.sql.get<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table} WHERE run_id = ?`, id)!.n,
    0,
  );
}

export const coldState = (harness: Harness, run: string) => ({
  ...harness.sql.get<{ archiving: string | null; archived: string | null }>(
    "SELECT archiving, archived FROM runs WHERE external_id = ?",
    run,
  )!,
});

// A finished run with a bit of everything: a child it waited on, a question
// that was answered, and a stream that was closed.
export function finishedRun(harness: Harness, workspace: string) {
  harness.worker("a", workspace, ["ok", "child"]);
  const root = harness.submit(workspace).executionId as string;
  const run = root.split(":")[0]!;
  const child = harness.child("a", 1, root, "child", [["raw", 1, []]]);
  harness.finish("a", child, 42);
  harness.call("a", 2, "select", [[{ type: "execution", id: child }], root, null, false, false]);
  harness.call("a", 3, "submit_input", [root, "Name?", {}, null, null, null, null, null, null]);
  const input = harness.reply("a", 3)[2] as string;
  harness.post("respond_input", { inputId: input, value: "Alice" });
  harness.call("a", 4, "stream_register", [root, 0, null]);
  const stream = harness.reply("a", 4)[2].id as string;
  harness.message("a", "stream_append", [root, 0, 0, ["raw", "x", []]]);
  harness.message("a", "stream_append", [root, 0, 1, ["raw", "y", []]]);
  harness.message("a", "stream_close", [root, 0, null]);
  harness.finish("a", root, "done");
  return { root, run, child, input, stream };
}

// Launchers. The harness keeps launches, polls and stops for the test to
// answer as a host would, or not at all, as a host that's lost them wouldn't.

// A workspace with a pool, `p`, that launches processes for the module `test`.
export function fleet(pool: Record<string, unknown> = {}) {
  const harness = new Harness(false, { launcherTypes: ["process"] });
  const { id: workspace } = harness.post("create_workspace", { name: "default" });
  const reply = harness.http({
    method: "POST",
    path: "/api/create_pool",
    query: {},
    headers: {},
    body: JSON.stringify({
      workspaceId: workspace,
      poolName: "p",
      pool: { modules: ["test"], launcher: { type: "process", directory: "/tmp" }, ...pool },
    }),
  });
  assert.equal(reply.status, 204, reply.body ?? "");
  return { harness, workspace: workspace as string };
}

// Takes the calls of one kind the engine has made of its launchers.
export function calls(harness: Harness, type: "launch" | "poll" | "stop"): any[] {
  const found = harness.launcherCalls.filter((c) => c.type === type);
  harness.launcherCalls = harness.launcherCalls.filter((c) => c.type !== type);
  return found;
}

// What a launched worker does: connects with the session it was given, and
// says what it can run, one thing at a time unless it's told otherwise.
export function connectLaunched(
  harness: Harness,
  conn: string,
  workspace: string,
  launch: any,
  { targets = ["ok"], concurrency = 1 }: { targets?: string[]; concurrency?: number } = {},
): void {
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
  harness.message(conn, "declare_targets", [{ test: { workflow: targets } }, concurrency]);
}

export const poolWorkers = (harness: Harness, workspace: string): any[] =>
  Object.values(harness.get(`workspaces/${workspace}/pools/p`).workers);

// Access

export const SECURE = { secret: "engine-secret", project: "p1" };

// A request made with a token, as a client would make it.
export function as(harness: Harness, token: string, method: string, path: string, body?: unknown) {
  const reply = harness.engine.http({
    method,
    path,
    query: {},
    headers: { authorization: `Bearer ${token}`, host: "p1.localhost:7777" },
    body: body === undefined ? "" : JSON.stringify(body),
  });
  return { status: reply.status, body: reply.body ? JSON.parse(reply.body) : null };
}

// An engine that requires auth, with two workspaces made with the super token.
export function secured() {
  const harness = new Harness(true, SECURE);
  const post = (name: string, body: unknown) =>
    as(harness, "super-token", "POST", `/api/${name}`, body).body;
  const staging = post("create_workspace", { name: "staging" }).id as string;
  const production = post("create_workspace", { name: "production" }).id as string;
  return { harness, post, staging, production };
}

// JWTs as Studio signs them.
export async function studio() {
  const { generateKeyPairSync, sign } = await import("node:crypto");
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const x = publicKey.export({ format: "jwk" }).x!;
  const jwks = JSON.stringify({ keys: [{ kty: "OKP", crv: "Ed25519", kid: "k1", x }] });
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const mint = (claims: object, kid = "k1") => {
    const signed = `${encode({ alg: "EdDSA", typ: "JWT", kid })}.${encode({
      iss: "https://studio.test",
      sub: "user-1",
      aud: "team-1:p1.localhost:7777",
      exp: 2_000,
      ...claims,
    })}`;
    return `${signed}.${sign(null, Buffer.from(signed), privateKey).toString("base64url")}`;
  };
  return { jwks, mint };
}

// A topic socket opened with a token, as a browser opens one.
export function topicSocket(harness: Harness, conn: string, token: string) {
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/topics",
    query: {},
    headers: {
      "sec-websocket-protocol": `bearer.${Buffer.from(token).toString("base64url")}, v1`,
      host: "p1.localhost:7777",
    },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set(conn, upgrade.attachment);
  harness.engine.opened(conn, upgrade.attachment);
}
