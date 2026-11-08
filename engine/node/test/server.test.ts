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
import { resolveProject } from "@coflux/core";
import { config, start } from "../src/server.ts";

const TOKEN = "super-secret";

test("Studio is an allowed origin unless the origins are set, even to none", () => {
  assert.deepEqual(config({}).allowOrigins, ["https://studio.coflux.com"]);
  assert.deepEqual(config({ COFLUX_ALLOW_ORIGINS: "http://localhost:7000" }).allowOrigins, [
    "http://localhost:7000",
  ]);
  assert.deepEqual(config({ COFLUX_ALLOW_ORIGINS: "" }).allowOrigins, []);
});

test("a project id is one label of a hostname, and the configured project is enforced however it's named", () => {
  const multi = { project: null, publicHost: "%.example.com" };
  const single = { project: "p1", publicHost: "%.example.com" };
  assert.deepEqual(resolveProject(multi, "p1.example.com", undefined), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject(multi, "P1.Example.com", undefined), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject(multi, "example.com", "p-2_x"), { ok: true, project: "p-2_x" });
  for (const id of ["../x", "a/../p1", "a/b", ".", "..", "P1", "-a", "a-", "a.b", "x".repeat(64), "a\0"]) {
    assert.deepEqual(resolveProject(multi, "example.com", id), {
      ok: false,
      status: 400,
      error: "invalid_project",
    }, id);
  }
  assert.deepEqual(resolveProject(multi, "a.b.example.com", undefined).ok, false);
  assert.deepEqual(resolveProject(single, "example.com", "p2"), {
    ok: false,
    status: 403,
    error: "project_mismatch",
  });
  assert.deepEqual(resolveProject(single, "example.com", "p1"), { ok: true, project: "p1" });
  assert.deepEqual(resolveProject(single, "p2.example.com", undefined).ok, false);
});

async function server() {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-server-"));
  const { server, stop } = await start({
    port: 0,
    dataDir,
    routing: { project: null, publicHost: "%.localhost" },
    engine: {
      version: "0.1.0",
      apiVersion: "0.1",
      requireAuth: true,
      superTokenHash: createHash("sha256").update(TOKEN).digest("hex"),
    },
    data: { retentionMs: null },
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
      send(port, "/api/discover", { headers: { host: "localhost", "x-project": project, ...headers } });

    assert.equal((await discover("../escape")).status, 400);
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
