// The Node host: which project a request reaches, and what's refused before a
// project's engine is asked anything.

import assert from "node:assert/strict";
import { type KeyObject, createHash, generateKeyPairSync, sign } from "node:crypto";
import { existsSync, mkdtempSync, readdirSync } from "node:fs";
import { type Server, createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { Engine, type EngineConfig, resolveProject, validProject } from "@coflux/core";
import WebSocket from "ws";
import { config, start } from "../src/server.ts";
import { TOKEN, send, server } from "./host.ts";

// A host on a data directory that's given, so that another can be started on
// it after this one's stopped, as a restart does.
async function serve(dataDir: string, engine: Partial<EngineConfig> = {}) {
  const { server, stop } = await start({
    port: 0,
    dataDir,
    routing: { project: null, publicHost: "%.localhost" },
    engine: {
      version: "0.1.0",
      apiVersion: "0.1",
      requireAuth: true,
      superTokenHash: createHash("sha256").update(TOKEN).digest("hex"),
      secret: "a-secret",
      ...engine,
    },
    telemetry: { retentionMs: null },
    allowOrigins: [],
    cliPath: "coflux",
  });
  return { port: (server.address() as AddressInfo).port, stop };
}

const BEARER = `bearer.${Buffer.from(TOKEN).toString("base64url")}`;

// The API of project `p1`, with the super token.
function api(port: number) {
  return async (name: string, body: unknown) => {
    const reply = await send(port, `/api/${name}`, {
      method: "POST",
      headers: { host: "p1.localhost", authorization: `Bearer ${TOKEN}`, "content-type": "application/json" },
      body: Buffer.from(JSON.stringify(body)),
    });
    return { status: reply.status, body: reply.body ? JSON.parse(reply.body) : null };
  };
}

// Frames from a socket, taken in the order they came, waited for if they
// haven't yet.
function frames(ws: WebSocket) {
  const queue: any[] = [];
  let waiting: (() => void) | null = null;
  ws.on("message", (data) => {
    queue.push(JSON.parse(data.toString()));
    waiting?.();
  });
  return async (match: (frame: any) => boolean = () => true): Promise<any> => {
    for (;;) {
      const index = queue.findIndex(match);
      if (index >= 0) return queue.splice(index, 1)[0];
      await new Promise<void>((resolve) => (waiting = resolve));
    }
  };
}

// Closed from this end, once the host has heard: one still open when the host
// stops is cut off after its project's database has closed.
const close = (ws: WebSocket) =>
  new Promise<void>((resolve) => {
    if (ws.readyState === WebSocket.CLOSED) resolve();
    ws.once("close", () => resolve());
    ws.close();
  });

const opened = (ws: WebSocket) =>
  new Promise<void>((resolve, reject) => {
    ws.once("open", () => resolve());
    ws.once("unexpected-response", (_request, response) => reject(new Error(`refused: ${response.statusCode}`)));
  });

// A worker as the CLI is one: a socket for its session, over which it's told
// what to run and says what happened.
async function worker(port: number, workspaceId: string, sessionId: string) {
  const ws = new WebSocket(
    `ws://127.0.0.1:${port}/worker?workspaceId=${workspaceId}`,
    [`session.${Buffer.from(sessionId).toString("base64url")}`, "v1"],
    { headers: { host: "p1.localhost" } },
  );
  const next = frames(ws);
  await opened(ws);
  const request = (request: string, params: unknown[]) => ws.send(JSON.stringify({ request, params }));
  return {
    ws,
    // What it's given back when it connects: the executions it has running.
    session: () => next((frame) => frame[0] === 0),
    execute: async () => (await next((frame) => frame[0] === 1 && frame[1].command === "execute"))[1].params,
    request,
    finish(id: string, value: unknown) {
      request("put_result", [id, ["raw", value, []]]);
      request("notify_terminated", [[id]]);
    },
  };
}

// A topic, as a client holds it after applying each update, until it's what's
// waited for.
async function topic(port: number, path: string) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}/topics`, [BEARER, "v1"], { headers: { host: "p1.localhost" } });
  const next = frames(ws);
  await opened(ws);
  ws.send(JSON.stringify([2, 1, path]));
  let value: any;
  return {
    ws,
    async until(done: (value: any) => boolean): Promise<any> {
      while (value === undefined || !done(value)) {
        const frame = await next();
        if (frame[0] === 0) throw new Error(frame[2]);
        if (frame[0] === 2) value = frame[2];
        if (frame[0] !== 3) continue;
        for (const [op, at, arg] of frame[2]) {
          const keys = op === 0 ? at.slice(0, -1) : at;
          let node = value;
          for (const key of keys) node = node[key];
          if (op === 0) node[at[at.length - 1]] = arg;
          else delete node[arg];
        }
      }
      return value;
    },
  };
}

test("Studio is an allowed origin unless the origins are set, even to none", () => {
  assert.deepEqual(config({}).allowOrigins, ["https://studio.coflux.com"]);
  assert.deepEqual(config({ COFLUX_ALLOW_ORIGINS: "http://localhost:7000" }).allowOrigins, [
    "http://localhost:7000",
  ]);
  assert.deepEqual(config({ COFLUX_ALLOW_ORIGINS: "" }).allowOrigins, []);
});

test("a project is named by its host alone, as one label of a hostname, and the configured project is enforced", () => {
  const multi = { project: null, publicHost: "%.example.com" };
  const single = { project: "p1", publicHost: "%.example.com" };
  const pinned = { project: "p1", publicHost: null };
  assert.deepEqual(resolveProject(multi, "p1.example.com"), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject(multi, "P1.Example.com:7777"), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject(multi, "p-2_x.example.com"), { ok: true, project: "p-2_x" });
  assert.deepEqual(resolveProject(multi, "example.com"), {
    ok: false,
    status: 400,
    error: "project_required",
  });
  assert.deepEqual(resolveProject(multi, "other.com"), { ok: false, status: 400, error: "invalid_host" });
  for (const id of ["-a", "a-", "a.b", "x".repeat(64)]) {
    assert.deepEqual(resolveProject(multi, `${id}.example.com`), {
      ok: false,
      status: 400,
      error: "invalid_project",
    }, id);
  }
  assert.equal(validProject("p-2_x"), true);
  for (const id of ["../x", "a/../p1", "a/b", ".", "..", "P1", "-a", "a-", "a.b", "x".repeat(64), "a\0", ""]) {
    assert.equal(validProject(id), false, id);
  }
  assert.deepEqual(resolveProject(single, "p2.example.com"), {
    ok: false,
    status: 403,
    error: "project_mismatch",
  });
  assert.deepEqual(resolveProject(single, "p1.example.com"), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject(single, "example.com"), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject(pinned, "anything.test"), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject({ project: null, publicHost: null }, "anything.test"), {
    ok: false,
    status: 500,
    error: "not_configured",
  });
});

test("a project is only made for a request that a new project would let in", async () => {
  const { port, dataDir, stop } = await server();
  try {
    const projects = join(dataDir, "projects");
    const discover = (project: string, headers: Record<string, string> = {}) =>
      send(port, "/api/discover", { headers: { host: `${project}.localhost`, ...headers } });

    assert.equal((await discover("../escape")).status, 400);
    // Only the host names a project.
    const named = await send(port, "/api/discover?project=p1", {
      headers: { host: "localhost", "x-project": "p1", authorization: `Bearer ${TOKEN}` },
    });
    assert.equal(named.status, 400);
    assert.equal(existsSync(join(projects, "p1")), false);
    assert.equal((await discover("a/../p1")).status, 400);
    assert.equal(existsSync(join(dataDir, "escape")), false);

    assert.equal((await discover("p1")).status, 401);
    assert.equal((await discover("p1", { authorization: "Bearer wrong" })).status, 401);
    assert.equal(existsSync(join(projects, "p1")), false, "nothing made for a refused request");

    assert.equal((await discover("p1", { authorization: `Bearer ${TOKEN}` })).status, 200);
    assert.equal(existsSync(join(projects, "p1", "engine.sqlite")), true);
    // Once it's there, the engine answers, as for any project.
    assert.equal((await discover("p1")).status, 401);
  } finally {
    stop();
  }
});

test("a request body over the limit is refused, whether or not it says how big it is", async () => {
  const { port, stop } = await server();
  try {
    const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}`, "content-type": "application/json" };
    const declared = await send(port, "/api/submit_workflow", {
      method: "POST",
      headers: { ...headers, "content-length": String(17 * 1024 * 1024) },
    });
    assert.equal(declared.status, 413);
    const chunk = Buffer.alloc(1024 * 1024, 0x20);
    const chunked = await send(port, "/api/submit_workflow", {
      method: "POST",
      headers,
      body: Array.from({ length: 17 }, () => chunk),
    });
    assert.equal(chunked.status, 413);
    // Under it, it reaches the engine.
    const fine = await send(port, "/api/submit_workflow", { method: "POST", headers, body: Buffer.from("{}") });
    assert.notEqual(fine.status, 413);
  } finally {
    stop();
  }
});

test("a run's logs are tailed over a socket, a page of history at a time, with what arrives since", async () => {
  const { port, stop } = await server();
  try {
    const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}`, "content-type": "application/json" };
    const log = (templates: string[]) =>
      send(port, "/logs", {
        method: "POST",
        headers,
        body: Buffer.from(
          JSON.stringify({
            messages: templates.map((template, timestamp) => ({
              runId: "R1",
              executionId: "R1:1:1",
              workspaceId: "W1",
              timestamp,
              level: 2,
              template,
            })),
          }),
        ),
      });
    assert.equal((await log(Array.from({ length: 1500 }, (_, i) => `m${i}`))).status, 200);

    const open = (path: string, token: string) =>
      new WebSocket(`ws://127.0.0.1:${port}${path}`, [`bearer.${Buffer.from(token).toString("base64url")}`, "v1"], {
        headers: { host: "p1.localhost" },
      });
    const refusal = (ws: WebSocket) =>
      new Promise<number>((resolve, reject) => {
        ws.on("unexpected-response", (_request, response) => resolve(response.statusCode!));
        ws.on("open", () => reject(new Error("opened")));
      });
    assert.equal(await refusal(open("/logs?run=R1", "wrong")), 401);
    assert.equal(await refusal(open("/logs", TOKEN)), 400);

    const ws = open("/logs?run=R1", TOKEN);
    const frames: any[] = [];
    let waiting: (() => void) | null = null;
    ws.on("message", (data) => {
      frames.push(JSON.parse(data.toString()));
      waiting?.();
    });
    const next = async () => {
      while (frames.length === 0) await new Promise<void>((resolve) => (waiting = resolve));
      return frames.shift();
    };
    const templates = (entries: any[]) => entries.map((entry) => entry.template);

    // The first page comes unasked.
    const [kind, first, more] = await next();
    assert.deepEqual([kind, first.length, more], [0, 1000, true]);
    assert.equal(ws.protocol, "v1");

    // What arrives isn't held back for the history, or included in it.
    assert.equal((await log(["late"])).status, 200);
    const live = await next();
    assert.deepEqual([live[0], templates(live[1])], [1, ["late"]]);

    ws.send("next");
    const rest = await next();
    assert.deepEqual([rest[0], rest[1].length, rest[2]], [0, 500, false]);
    assert.equal(rest[1].at(-1).template, "m1499");

    // Anything else it says is a mistake.
    const closed = new Promise<number>((resolve) => ws.on("close", resolve));
    ws.send("more");
    assert.equal(await closed, 4000);
  } finally {
    stop();
  }
});

test("a tail opened with a service token is closed when the token is revoked", async () => {
  const { port, stop } = await server();
  try {
    const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}`, "content-type": "application/json" };
    const post = (path: string, body: unknown) =>
      send(port, path, { method: "POST", headers, body: Buffer.from(JSON.stringify(body)) });
    const created = JSON.parse((await post("/api/create_token", { name: "reader" })).body);
    const open = () =>
      new WebSocket(
        `ws://127.0.0.1:${port}/logs?run=R1`,
        [`bearer.${Buffer.from(created.token).toString("base64url")}`, "v1"],
        { headers: { host: "p1.localhost" } },
      );

    const ws = open();
    await new Promise((resolve) => ws.once("message", resolve));
    const closed = new Promise<[number, string]>((resolve) => {
      ws.on("close", (code, reason) => resolve([code, reason.toString()]));
    });
    assert.equal((await post("/api/revoke_token", { externalId: created.externalId })).status, 204);
    assert.deepEqual(await closed, [4000, "token_revoked"]);

    const again = open();
    const status = await new Promise<number>((resolve) => {
      again.on("unexpected-response", (_request, response) => resolve(response.statusCode!));
    });
    assert.equal(status, 401);
  } finally {
    stop();
  }
});

test("a blob is kept under its hash, and one sent under another hash is refused and left nowhere", async () => {
  const { port, dataDir, stop } = await server();
  try {
    const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}` };
    const put = (key: string, body: Buffer) => send(port, `/blobs/${key}`, { method: "PUT", headers, body });
    const content = Buffer.from([0, 1, 2, 0xfe, 0xff]);
    const key = createHash("sha256").update(content).digest("hex");
    assert.equal((await put(key, content)).status, 204);
    const got = await send(port, `/blobs/${key}`, { headers });
    assert.equal(got.status, 200);
    assert.equal(got.headers["content-length"], "5");
    assert.deepEqual(got.bytes, content);

    const other = createHash("sha256").update("other").digest("hex");
    const refused = await put(other, content);
    assert.deepEqual([refused.status, JSON.parse(refused.body)], [400, { error: "hash_mismatch" }]);
    assert.equal((await send(port, `/blobs/${other}`, { headers })).status, 404);
    assert.deepEqual(readdirSync(join(dataDir, "tmp")), []);
  } finally {
    stop();
  }
});

test("a worker's session outlives the host, and what it finished while away is taken when it reconnects", { timeout: 20_000 }, async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-engine-"));
  let host = await serve(dataDir);
  try {
    let post = api(host.port);
    const { id: workspaceId } = (await post("create_workspace", { name: "default" })).body;
    const { sessionId } = (await post("create_session", { workspaceId })).body;
    const first = await worker(host.port, workspaceId, sessionId);
    assert.deepEqual(await first.session(), [0, sessionId.split(".")[0], []]);
    assert.equal(first.ws.protocol, "v1");
    first.request("declare_targets", [{ test: { workflow: ["ok"] } }, 1]);
    const { runId, executionId } = (
      await post("submit_workflow", { workspaceId, module: "test", target: "ok", arguments: [] })
    ).body;
    const [id, module, target, , run, workspace] = await first.execute();
    assert.deepEqual([id, module, target, run, workspace], [executionId, "test", "ok", runId, workspaceId]);

    await close(first.ws);
    host.stop();
    host = await serve(dataDir);
    post = api(host.port);
    const again = await worker(host.port, workspaceId, sessionId);
    assert.deepEqual(await again.session(), [0, sessionId.split(".")[0], [executionId]]);
    again.finish(executionId, 42);
    const watched = await topic(host.port, `workspaces/${workspaceId}/runs/${runId}`);
    const shown = await watched.until((value) => value.steps[`${runId}:1`].executions["1"].result !== null);
    assert.equal(shown.steps[`${runId}:1`].executions["1"].result.value.data, 42);
    await close(again.ws);
    await close(watched.ws);
  } finally {
    host.stop();
  }
});

test("settled runs are on disk by the time rotating answers, and are read and re-run from there after a restart", { timeout: 20_000 }, async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-engine-"));
  let host = await serve(dataDir);
  try {
    let post = api(host.port);
    const { id: workspaceId } = (await post("create_workspace", { name: "default" })).body;
    const { sessionId } = (await post("create_session", { workspaceId })).body;
    let w = await worker(host.port, workspaceId, sessionId);
    w.request("declare_targets", [{ test: { workflow: ["ok"] } }, 1]);
    const { runId, executionId } = (
      await post("submit_workflow", { workspaceId, module: "test", target: "ok", arguments: [] })
    ).body;
    await w.execute();
    w.finish(executionId, 42);
    const path = `workspaces/${workspaceId}/runs/${runId}`;
    const watched = await topic(host.port, path);
    const before = await watched.until((value) => value.steps[`${runId}:1`].executions["1"].result !== null);
    await close(watched.ws);

    assert.equal((await post("rotate_epoch", {})).status, 204);
    const archive = join(dataDir, "projects", "p1", "archive");
    assert.deepEqual(readdirSync(archive), [Buffer.from(runId).toString("hex")]);

    await close(w.ws);
    host.stop();
    host = await serve(dataDir);
    post = api(host.port);
    const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}` };
    const read = await send(host.port, `/topics/${path}`, { headers });
    assert.equal(read.status, 200);
    assert.deepEqual(JSON.parse(read.body), before);

    w = await worker(host.port, workspaceId, sessionId);
    w.request("declare_targets", [{ test: { workflow: ["ok"] } }, 1]);
    assert.equal((await post("rerun_step", { workspaceId, stepId: `${runId}:1` })).body.attempt, 2);
    const [rerun] = await w.execute();
    assert.equal(rerun, `${runId}:1:2`);
    w.finish(rerun, 99);
    const after = await topic(host.port, path);
    const shown = await after.until((value) => value.steps[`${runId}:1`].executions["2"]?.result != null);
    assert.equal(shown.steps[`${runId}:1`].executions["2"].result.value.data, 99);
    await close(w.ws);
    await close(after.ws);
  } finally {
    host.stop();
  }
});

test("what's delayed is sent by the host's timer once it's due", { timeout: 20_000 }, async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-engine-"));
  const host = await serve(dataDir);
  try {
    const post = api(host.port);
    const { id: workspaceId } = (await post("create_workspace", { name: "default" })).body;
    const { sessionId } = (await post("create_session", { workspaceId })).body;
    const w = await worker(host.port, workspaceId, sessionId);
    w.request("declare_targets", [{ test: { workflow: ["ok"] } }, 1]);
    const submitted = Date.now();
    const { executionId } = (
      await post("submit_workflow", { workspaceId, module: "test", target: "ok", arguments: [], delayMs: 50 })
    ).body;
    const [id] = await w.execute();
    assert.equal(id, executionId);
    assert.ok(Date.now() - submitted >= 50, "not before it's due");
    await close(w.ws);
  } finally {
    host.stop();
  }
});

test("the settings are read from the environment, and one that can't be used stops the engine from starting", () => {
  const { engine, telemetry } = config({
    COFLUX_HOLD: "quota_exceeded",
    COFLUX_MAX_RUN_STEPS: "100",
    COFLUX_MAX_WORKERS: "3",
    COFLUX_MAX_QUEUED: "50",
    COFLUX_ARCHIVE_THRESHOLD: "1000",
    COFLUX_STUDIO_URL: "https://studio.test//",
    COFLUX_STUDIO_TEAMS: "team-1, team-2,",
    COFLUX_LAUNCHER_TYPES: "process,ecs",
    COFLUX_TELEMETRY_RETENTION_DAYS: "0",
  });
  assert.deepEqual(engine.hold, { reason: "quota_exceeded" });
  assert.deepEqual(engine.limits, { runSteps: 100, workers: 3, queued: 50 });
  assert.equal(engine.archiveThreshold, 1000);
  assert.equal(engine.studioUrl, "https://studio.test");
  assert.deepEqual(engine.studioTeams, ["team-1", "team-2"]);
  assert.deepEqual(engine.launcherTypes, ["process", "ecs"]);
  assert.equal(telemetry.retentionMs, null, "kept for ever");

  // Unset, there's no hold or limit, and auth is on.
  const defaults = config({});
  assert.equal(defaults.engine.hold, null);
  assert.deepEqual(defaults.engine.limits, {});
  assert.equal(defaults.engine.requireAuth, true);
  assert.equal(defaults.engine.studioTeams, null);
  assert.equal("archiveThreshold" in defaults.engine, false);
  assert.equal(defaults.telemetry.retentionMs, 30 * 24 * 60 * 60 * 1000);
  assert.equal(config({ COFLUX_REQUIRE_AUTH: "False" }).engine.requireAuth, false);

  for (const [name, value] of [
    ["COFLUX_HOLD", "Quota exceeded"],
    ["COFLUX_HOLD", "x".repeat(65)],
    ["COFLUX_MAX_QUEUED", "0"],
    ["COFLUX_MAX_WORKERS", "2.5"],
    ["COFLUX_MAX_RUN_STEPS", "lots"],
    ["COFLUX_TELEMETRY_RETENTION_DAYS", "-1"],
    ["COFLUX_PROJECT", "../p1"],
  ] as const) {
    assert.throws(() => config({ [name]: value }), new RegExp(`invalid ${name}`), `${name}=${value}`);
  }
});

test("a hold and limits from the environment apply to every project the host serves", { timeout: 20_000 }, async () => {
  const hash = createHash("sha256").update(TOKEN).digest("hex");
  const settings = (env: Record<string, string>) =>
    config({
      PORT: "0",
      COFLUX_DATA_DIR: mkdtempSync(join(tmpdir(), "coflux-engine-")),
      COFLUX_PUBLIC_HOST: "%.localhost",
      COFLUX_SUPER_TOKEN_HASH: hash,
      ...env,
    });
  const portOf = ({ server }: { server: Server }) => (server.address() as AddressInfo).port;
  const run = (workspaceId: string) => ({ workspaceId, module: "test", target: "ok", arguments: [] });

  const held = await start(settings({ COFLUX_HOLD: "quota_exceeded" }));
  try {
    const post = api(portOf(held));
    const discovered = await send(portOf(held), "/api/discover", {
      headers: { host: "p1.localhost", authorization: `Bearer ${TOKEN}` },
    });
    assert.deepEqual(JSON.parse(discovered.body).hold, { reason: "quota_exceeded" });
    const { id } = (await post("create_workspace", { name: "default" })).body;
    assert.deepEqual(await post("submit_workflow", run(id)), {
      status: 403,
      body: { error: "held", details: { reason: "quota_exceeded" } },
    });
  } finally {
    held.stop();
  }

  const limited = await start(settings({ COFLUX_MAX_QUEUED: "1" }));
  try {
    const post = api(portOf(limited));
    const { id } = (await post("create_workspace", { name: "default" })).body;
    assert.equal((await post("submit_workflow", run(id))).status, 200);
    assert.deepEqual(await post("submit_workflow", run(id)), {
      status: 429,
      body: { error: "limit_exceeded", details: { limit: "queued", max: 1 } },
    });
  } finally {
    limited.stop();
  }
});

// Studio's keys, served as Studio serves them, with a count of each time
// they're fetched. Tokens are signed by any of the keys it's been given,
// whether it's serving that key or not.
async function studioKeys() {
  const signers = new Map<string, KeyObject>();
  const published: object[] = [];
  let fetches = 0;
  const http = createServer((request, response) => {
    if (request.url !== "/.well-known/jwks.json") return void response.writeHead(404).end();
    fetches++;
    response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ keys: published }));
  });
  await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
  const url = `http://127.0.0.1:${(http.address() as AddressInfo).port}`;
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  return {
    url,
    get fetches() {
      return fetches;
    },
    key(kid: string, publish = true) {
      const { publicKey, privateKey } = generateKeyPairSync("ed25519");
      signers.set(kid, privateKey);
      if (publish) published.push({ kty: "OKP", crv: "Ed25519", kid, x: publicKey.export({ format: "jwk" }).x });
    },
    mint(kid: string, claims: object = {}) {
      const now = Math.floor(Date.now() / 1000);
      const signed = `${encode({ alg: "EdDSA", typ: "JWT", kid })}.${encode({
        iss: url,
        sub: "user-1",
        aud: "team-1:p1.localhost",
        exp: now + 3600,
        iat: now,
        ...claims,
      })}`;
      return `${signed}.${sign(null, Buffer.from(signed), signers.get(kid)!).toString("base64url")}`;
    },
    stop() {
      http.close();
      http.closeAllConnections();
    },
  };
}

test("Studio's keys are fetched from Studio when a token needs them, and again for a key that's new", { timeout: 20_000 }, async (t) => {
  // Only the clock is faked: it decides when the keys may be fetched again.
  t.mock.timers.enable({ apis: ["Date"], now: Date.now() });
  const studio = await studioKeys();
  studio.key("k1");
  const { port, stop } = await server({ studioUrl: studio.url, studioTeams: ["team-1"] });
  try {
    const discover = async (token: string) => {
      const reply = await send(port, "/api/discover", {
        headers: { host: "p1.localhost", authorization: `Bearer ${token}` },
      });
      const workspaces = reply.status === 200 ? JSON.parse(reply.body).access.workspaces : null;
      return { status: reply.status, workspaces };
    };
    // A project is made for a Studio token, as for the super token.
    assert.deepEqual(await discover(studio.mint("k1", { workspaces: ["staging", "dev/*"] })), {
      status: 200,
      workspaces: ["staging", "dev/*"],
    });
    const fetched = studio.fetches;
    assert.ok(fetched > 0);
    assert.equal((await discover(studio.mint("k1"))).status, 200);
    assert.equal(studio.fetches, fetched, "the keys are kept");

    for (const claims of [
      { exp: Math.floor(Date.now() / 1000) - 60 },
      { nbf: Math.floor(Date.now() / 1000) + 3600 },
      { iss: "https://evil.test" },
      { aud: "team-2:p1.localhost" },
      { aud: "team-1:p2.localhost" },
    ]) {
      assert.equal((await discover(studio.mint("k1", claims))).status, 401, JSON.stringify(claims));
    }
    studio.key("unpublished", false);
    assert.equal((await discover(studio.mint("unpublished"))).status, 401);

    // Studio starts signing with a new key, and the engine finds it once it's
    // let look again.
    t.mock.timers.tick(1_000);
    studio.key("k2");
    const before = studio.fetches;
    assert.equal((await discover(studio.mint("k2"))).status, 200);
    assert.equal(studio.fetches, before + 1);
    assert.equal((await discover(studio.mint("k1"))).status, 200, "the old key still works");

    // Studio gone, what's held still works, and nothing more is let in.
    studio.stop();
    t.mock.timers.tick(1_000);
    studio.key("k3", false);
    assert.equal((await discover(studio.mint("k3"))).status, 401);
    assert.equal((await discover(studio.mint("k2"))).status, 200);
  } finally {
    stop();
    studio.stop();
  }
});

test("a preflight is answered for any host, and only an allowed origin is named in what's sent", async () => {
  const { port, stop } = await server({}, { allowOrigins: ["https://studio.test", "http://localhost:*"] });
  try {
    const preflight = await send(port, "/api/submit_workflow", {
      method: "OPTIONS",
      headers: { host: "not-a-project", origin: "https://studio.test" },
    });
    assert.equal(preflight.status, 204);
    assert.equal(preflight.headers["access-control-allow-origin"], "https://studio.test");
    assert.match(String(preflight.headers["access-control-allow-headers"]), /x-api-version/);

    const discover = (origin: string) =>
      send(port, "/api/discover", { headers: { host: "p1.localhost", authorization: `Bearer ${TOKEN}`, origin } });
    const allowed = await discover("http://localhost:7000");
    assert.equal(allowed.headers["access-control-allow-origin"], "http://localhost:7000");
    assert.equal((await discover("https://evil.test")).headers["access-control-allow-origin"], undefined);
    // Refusals carry them too, so a browser can read why.
    const refused = await send(port, "/api/discover", {
      headers: { host: "p1.localhost", origin: "https://studio.test" },
    });
    assert.equal(refused.status, 401);
    assert.equal(refused.headers["access-control-allow-origin"], "https://studio.test");
  } finally {
    stop();
  }
});

test("blobs and logs take a session's token or the super token, and nothing else", async () => {
  const { port, stop } = await server();
  try {
    const post = api(port);
    const { id: workspaceId } = (await post("create_workspace", { name: "default" })).body;
    const { sessionId } = (await post("create_session", { workspaceId })).body;
    const key = createHash("sha256").update("content").digest("hex");
    const blob = (token?: string) =>
      send(port, `/blobs/${key}`, {
        method: "PUT",
        headers: { host: "p1.localhost", ...(token ? { authorization: `Bearer ${token}` } : {}) },
        body: Buffer.from("content"),
      });
    const logs = (token: string) =>
      send(port, "/logs", {
        method: "POST",
        headers: { host: "p1.localhost", authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: Buffer.from(JSON.stringify({ messages: [] })),
      });
    assert.equal((await blob()).status, 401);
    assert.equal((await blob("wrong")).status, 401);
    assert.equal((await blob(`${sessionId}x`)).status, 401);
    assert.equal((await logs("wrong")).status, 401);
    assert.equal((await blob(sessionId)).status, 204);
    assert.equal((await logs(sessionId)).status, 200);
    assert.equal((await blob(TOKEN)).status, 204);
  } finally {
    stop();
  }
});

test("a socket is refused for a host that names no project, for a worker of a project that isn't there, and for what the engine won't open", async () => {
  const { port, dataDir, stop } = await server();
  try {
    const refusal = (path: string, host: string, protocols: string[] = ["v1"]) =>
      new Promise<number>((resolve, reject) => {
        const ws = new WebSocket(`ws://127.0.0.1:${port}${path}`, protocols, { headers: { host } });
        ws.on("unexpected-response", (_request, response) => resolve(response.statusCode!));
        ws.on("open", () => reject(new Error("opened")));
      });
    const session = [`session.${Buffer.from("s.secret").toString("base64url")}`, "v1"];
    assert.equal(await refusal("/topics", "localhost"), 400);
    // A worker's session can't be with a project nothing has made.
    assert.equal(await refusal("/worker?workspaceId=w", "p2.localhost", session), 401);
    assert.equal(existsSync(join(dataDir, "projects", "p2")), false);

    const post = api(port);
    await post("create_workspace", { name: "default" });
    assert.equal(await refusal("/topics", "p1.localhost"), 401);
    assert.equal(await refusal("/elsewhere", "p1.localhost", [BEARER, "v1"]), 404);

    // Nor is one opened for a worker with no session it can resume.
    assert.equal(await refusal("/worker?workspaceId=w", "p1.localhost", session), 401);
    assert.equal(await refusal("/worker?workspaceId=w", "p1.localhost"), 401);
  } finally {
    stop();
  }
});

test("a worker that sends what can't be read is closed as having broken the protocol", { timeout: 20_000 }, async () => {
  const { port, stop } = await server();
  try {
    const post = api(port);
    const { id: workspaceId } = (await post("create_workspace", { name: "default" })).body;
    const { sessionId } = (await post("create_session", { workspaceId })).body;
    const w = await worker(port, workspaceId, sessionId);
    await w.session();
    const closed = new Promise<[number, string]>((resolve) =>
      w.ws.on("close", (code, reason) => resolve([code, reason.toString()])),
    );
    w.ws.send("not json");
    assert.deepEqual(await closed, [4000, "protocol_error"]);
    // Time for the host to hear the close too, before it stops.
    await send(port, "/api/discover", { headers: { host: "p1.localhost", authorization: `Bearer ${TOKEN}` } });
  } finally {
    stop();
  }
});

test("a message over the limit, or a frame that isn't one, closes its socket and not the engine", { timeout: 20_000 }, async () => {
  const { port, stop } = await server();
  try {
    const post = api(port);
    const { id: workspaceId } = (await post("create_workspace", { name: "default" })).body;
    const { sessionId } = (await post("create_session", { workspaceId })).body;
    const closing = (ws: WebSocket) => new Promise<number>((resolve) => ws.on("close", resolve));

    // Under the limit, it's read, and found not to be a message.
    const under = await worker(port, workspaceId, sessionId);
    await under.session();
    const underClosed = closing(under.ws);
    under.ws.send(" ".repeat(16 * 1024 * 1024));
    assert.equal(await underClosed, 4000);

    // The limit is on the message, and not on each of its fragments.
    const w = await worker(port, workspaceId, sessionId);
    await w.session();
    const workerClosed = closing(w.ws);
    w.ws.on("error", () => {});
    for (let i = 0; i < 3; i++) w.ws.send(Buffer.alloc(6 * 1024 * 1024, " "), { binary: false, fin: false });
    assert.equal(await workerClosed, 1009);

    const client = new WebSocket(`ws://127.0.0.1:${port}/topics`, [BEARER, "v1"], { headers: { host: "p1.localhost" } });
    await opened(client);
    const clientClosed = closing(client);
    client.send(" ".repeat(64 * 1024 + 1));
    assert.equal(await clientClosed, 1009);

    const malformed = new WebSocket(`ws://127.0.0.1:${port}/topics`, [BEARER, "v1"], { headers: { host: "p1.localhost" } });
    await opened(malformed);
    const malformedClosed = closing(malformed);
    (malformed as unknown as { _socket: { write(data: Buffer): void } })._socket.write(Buffer.from([0xff, 0x00]));
    assert.equal(await malformedClosed, 1002);

    assert.equal((await post("create_workspace", { name: "after" })).status, 200);
  } finally {
    stop();
  }
});

test("nothing a refused worker sends is read", { timeout: 20_000 }, async (t) => {
  const { port, stop } = await server();
  try {
    const { id: workspaceId } = (await api(port)("create_workspace", { name: "default" })).body;
    const { sessionId } = (await api(port)("create_session", { workspaceId })).body;
    const message = t.mock.method(Engine.prototype, "message");
    // Its session is real, but for another workspace, which is found once it's open.
    const session = `session.${Buffer.from(sessionId).toString("base64url")}`;
    const ws = new WebSocket(`ws://127.0.0.1:${port}/worker?workspaceId=w`, [session, "v1"], { headers: { host: "p1.localhost" } });
    ws.on("open", () => ws.send("[]"));
    const code = await new Promise<number>((resolve) => ws.on("close", resolve));
    assert.equal(code, 4000);
    await api(port)("create_workspace", { name: "after" });
    assert.equal(message.mock.callCount(), 0);
  } finally {
    stop();
  }
});

test("a client that goes while its upgrade is being answered doesn't take the engine with it", { timeout: 20_000 }, async () => {
  const { port, stop } = await server();
  try {
    await api(port)("create_workspace", { name: "default" });
    for (let i = 0; i < 100; i++) {
      const socket = connect(port, "127.0.0.1");
      socket.on("error", () => {});
      await new Promise((resolve) => socket.once("connect", resolve));
      socket.write(
        "GET /nope HTTP/1.1\r\nHost: p1.localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
          "Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\nSec-WebSocket-Version: 13\r\n\r\n",
      );
      if (i % 3) await new Promise((resolve) => setTimeout(resolve, i % 3));
      socket.resetAndDestroy();
    }
    assert.equal((await api(port)("create_workspace", { name: "after" })).status, 200);
  } finally {
    stop();
  }
});

test("what's delayed for longer than a timer can wait doesn't keep waking the engine", async (t) => {
  const { port, stop } = await server();
  try {
    const { id: workspaceId } = (await api(port)("create_workspace", { name: "default" })).body;
    const wake = t.mock.method(Engine.prototype, "wake");
    const delayMs = 30 * 24 * 60 * 60 * 1000;
    const submitted = await api(port)("submit_workflow", { workspaceId, module: "m", target: "t", arguments: [], delayMs });
    assert.equal(submitted.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 200));
    assert.equal(wake.mock.callCount(), 0);
  } finally {
    stop();
  }
});

test("a data directory is only used by one engine at a time", async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-engine-"));
  const first = await serve(dataDir);
  try {
    await assert.rejects(async () => serve(dataDir), /another engine is using the data directory/);
  } finally {
    first.stop();
  }
  (await serve(dataDir)).stop();
});
