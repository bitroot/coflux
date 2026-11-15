// The Node host: which project a request reaches, and what's refused before a
// project's engine is asked anything.

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync } from "node:fs";
import { request } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { resolveProject, validProject } from "@coflux/core";
import WebSocket from "ws";
import { config, start } from "../src/server.ts";

const TOKEN = "super-secret";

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

async function server() {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-engine-"));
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
    },
    telemetry: { retentionMs: null },
    allowOrigins: [],
    cliPath: "coflux",
  });
  const { port } = server.address() as AddressInfo;
  return { port, dataDir, stop };
}

function send(
  port: number,
  path: string,
  options: { headers?: Record<string, string>; method?: string; body?: Buffer | Buffer[] } = {},
): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const outgoing = request(
      { host: "127.0.0.1", port, path, method: options.method ?? "GET", headers: options.headers, agent: false },
      (response) => {
        let body = "";
        response.on("data", (chunk) => (body += chunk));
        response.on("end", () => resolve({ status: response.statusCode!, body }));
      },
    );
    // A server that answers before reading everything may close mid-upload.
    outgoing.on("error", (error: NodeJS.ErrnoException) => {
      if (error.code !== "EPIPE" && error.code !== "ECONNRESET") reject(error);
    });
    const parts = options.body === undefined ? [] : Array.isArray(options.body) ? options.body : [options.body];
    for (const part of parts) outgoing.write(part);
    outgoing.end();
  });
}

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
