// Which version of the API a client expects, and what the engine says of its
// own: the version it's built as, and the API version that follows from it.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import WebSocket from "ws";
import { config } from "../src/server.ts";
import { Harness, setup } from "./harness.ts";
import { TOKEN, send, server } from "./host.ts";

test("while the version is 0.x, the API version is its major and minor", () => {
  const version = readFileSync(new URL("../../../VERSION", import.meta.url), "utf8").trim();
  const [, minor] = /^0\.(\d+)\./.exec(version)!;
  const { engine } = config({});
  assert.equal(engine.version, version);
  assert.equal(engine.apiVersion, `0.${minor}`);
});

test("a request that expects another API version is refused, with the engine's version, and one that expects this one or none is taken", () => {
  const { harness } = setup({ version: "0.4.2", apiVersion: "0.4" });
  const discover = (headers: Record<string, string>) => {
    const reply = harness.http({ method: "GET", path: "/api/discover", query: {}, headers, body: "" });
    return { status: reply.status, body: JSON.parse(reply.body!) };
  };
  assert.deepEqual(discover({ "x-api-version": "99.99" }), {
    status: 409,
    // `server` is still read by older CLIs.
    body: { error: "version_mismatch", details: { engine: "0.4.2", server: "0.4.2", expected: "99.99" } },
  });
  assert.equal(harness.request("create_workspace", { name: "other" }, { "x-api-version": "0.3" }).status, 409);
  assert.equal(Object.keys(harness.get("workspaces")).length, 1, "nothing done for a refused request");

  const matching = discover({ "x-api-version": "0.4" });
  assert.equal(matching.status, 200);
  assert.deepEqual([matching.body.version, matching.body.api_version], ["0.4.2", "0.4"]);
  assert.equal(discover({}).status, 200);
});

test("discovery says which launcher types pools can be made with here, none unless some are configured", () => {
  const discover = (harness: Harness) =>
    JSON.parse(harness.http({ method: "GET", path: "/api/discover", query: {}, headers: {}, body: "" }).body!);
  assert.deepEqual(discover(setup({ launcherTypes: ["ecs", "lambda"] }).harness).launcherTypes, ["ecs", "lambda"]);
  assert.deepEqual(discover(new Harness(false)).launcherTypes, []);
});

test("discovery says where the host issues tokens from, for a role to trust, if it does", () => {
  const discover = (harness: Harness) =>
    JSON.parse(harness.http({ method: "GET", path: "/api/discover", query: {}, headers: {}, body: "" }).body!);
  const issuer = "https://abc234.cflx.io";
  assert.equal(discover(setup({ identityIssuer: issuer }).harness).identityIssuer, issuer);
  assert.equal(discover(new Harness(false)).identityIssuer, null);
});

test("a socket that expects another API version is refused before it's opened", () => {
  const harness = new Harness(false, { version: "0.4.2", apiVersion: "0.4" });
  const upgrade = (path: string, version?: string) =>
    harness.engine.upgrade({
      method: "GET",
      path,
      query: version === undefined ? {} : { version },
      headers: {},
      body: "",
    });
  for (const path of ["/worker", "/topics"]) {
    const refused = upgrade(path, "0.3");
    assert.ok(!refused.ok, path);
    assert.equal(refused.response.status, 409);
    assert.deepEqual(JSON.parse(refused.response.body!), {
      error: "version_mismatch",
      details: { engine: "0.4.2", server: "0.4.2", expected: "0.3" },
    });
  }
  // One that expects this version, or none, gets as far as who it's from.
  for (const version of ["0.4", undefined]) {
    assert.ok(upgrade("/topics", version).ok);
    const refused = upgrade("/worker", version);
    assert.ok(!refused.ok);
    assert.equal(refused.response.status, 401);
  }
});

test("the host reports its versions, and passes on a client's expectation, for requests and sockets", async () => {
  const { port, stop } = await server({ version: "0.4.2", apiVersion: "0.4" });
  try {
    const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}` };
    const discovered = await send(port, "/api/discover", { headers });
    assert.equal(discovered.status, 200);
    const body = JSON.parse(discovered.body);
    assert.deepEqual([body.version, body.api_version], ["0.4.2", "0.4"]);
    const mismatched = await send(port, "/api/discover", { headers: { ...headers, "x-api-version": "99.99" } });
    assert.equal(mismatched.status, 409);
    assert.equal(JSON.parse(mismatched.body).error, "version_mismatch");

    const refusal = await new Promise<[number, string]>((resolve, reject) => {
      const ws = new WebSocket(
        `ws://127.0.0.1:${port}/topics?version=99.99`,
        [`bearer.${Buffer.from(TOKEN).toString("base64url")}`, "v1"],
        { headers: { host: "p1.localhost" } },
      );
      ws.on("unexpected-response", (_request, response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", () => resolve([response.statusCode!, Buffer.concat(chunks).toString()]));
      });
      ws.on("open", () => reject(new Error("opened")));
    });
    assert.equal(refusal[0], 409);
    assert.equal(JSON.parse(refusal[1]).error, "version_mismatch");
  } finally {
    stop();
  }
});
