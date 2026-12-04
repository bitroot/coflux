// Who a request is from: the super token, a session's token, and Studio's
// tokens, and what's recorded as having been done by whom.

import assert from "node:assert/strict";
import { test } from "node:test";
import { plausibleToken, sha256, studioKeyId } from "@coflux/core";
import { CONFIG, Harness } from "./harness.ts";
import { SECURE, as, secured, studio, topicSocket } from "./scenarios.ts";

test("the data plane takes a live session's token, and nothing else", () => {
  const harness = new Harness(true);
  const token = "super-token";
  const headers = { authorization: `Bearer ${token}` };
  const created = harness.engine.http({
    method: "POST",
    path: "/api/create_workspace",
    query: {},
    headers,
    body: JSON.stringify({ name: "default" }),
  });
  const workspaceId = JSON.parse(created.body!).id;
  const session = harness.engine.http({
    method: "POST",
    path: "/api/create_session",
    query: {},
    headers,
    body: JSON.stringify({ workspaceId }),
  });
  const { sessionId } = JSON.parse(session.body!);

  assert.equal(harness.engine.authorizedForData(null), false);
  assert.equal(harness.engine.authorizedForData("wrong"), false);
  assert.equal(harness.engine.authorizedForData(`${sessionId}x`), false);
  assert.equal(harness.engine.authorizedForData(token), true);
  assert.equal(harness.engine.authorizedForData(sessionId), true);
  const api = harness.engine.http({
    method: "POST",
    path: "/api/create_workspace",
    query: {},
    headers: { authorization: `Bearer ${sessionId}` },
    body: JSON.stringify({ name: "other" }),
  });
  assert.equal(api.status, 401, "a session token doesn't open the API");
  // A launched worker looks its workspace up with the token it was given.
  const topic = harness.engine.http({
    method: "GET",
    path: "/topics/workspaces",
    query: {},
    headers: { authorization: `Bearer ${sessionId}` },
    body: "",
  });
  assert.equal(topic.status, 200);
  assert.deepEqual(Object.keys(JSON.parse(topic.body!)), [workspaceId]);
});

test("a session says who asked for it, across losing memory, and a pool's worker's is nobody's", () => {
  const harness = new Harness(true, { ...SECURE, launcherTypes: ["process"] });
  const post = (token: string, name: string, body: unknown) =>
    as(harness, token, "POST", `/api/${name}`, body).body;
  const workspace = post("super-token", "create_workspace", { name: "staging" }).id as string;
  const { token, externalId } = post("super-token", "create_token", { name: "ci" });
  const sessions = () =>
    as(harness, "super-token", "GET", `/topics/workspaces/${workspace}/sessions`).body;
  const created = (name: string) =>
    (post(name, "create_session", { workspaceId: workspace }).sessionId as string).split(".")[0]!;

  const mine = created(token);
  // The super token is nobody in particular.
  const anyones = created("super-token");
  assert.deepEqual(sessions()[mine].createdBy, { type: "token", externalId });
  assert.equal(sessions()[anyones].createdBy, null);
  harness.restart();
  assert.deepEqual(sessions()[mine].createdBy, { type: "token", externalId });

  // A pool's worker is launched for what the token submits, but it's the
  // engine's own, not the token's.
  post(token, "create_pool", {
    workspaceId: workspace,
    poolName: "p",
    pool: { modules: ["test"], launcher: { type: "process", directory: "/tmp" } },
  });
  post(token, "submit_workflow", { workspaceId: workspace, module: "test", target: "ok", arguments: [] });
  assert.equal(harness.launcherCalls.filter((call) => call.type === "launch").length, 1);
  const launched = Object.entries(sessions() as Record<string, any>).filter(
    ([id]) => id !== mine && id !== anyones,
  );
  assert.equal(launched.length, 1);
  assert.equal(launched[0]![1].poolName, "p");
  assert.equal(launched[0]![1].createdBy, null);
});

test("Studio's keys are fetched through the host, and kept across losing memory", async () => {
  const { jwks, mint } = await studio();
  const harness = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  const url = "https://studio.test/.well-known/jwks.json";
  const request = (token: string) => ({
    method: "GET",
    path: "/api/discover",
    query: {},
    headers: { authorization: `Bearer ${token}`, host: "p1.localhost:7777" },
    body: "",
  });
  const token = mint({ workspaces: ["staging"] });
  assert.deepEqual(harness.engine.prefetch(request(token)), [{ type: "url", url }]);
  assert.equal(harness.engine.http(request(token)).status, 401, "not until they're fetched");
  harness.engine.fetched(url, 200, jwks);
  assert.deepEqual(harness.engine.prefetch(request(token)), []);
  assert.deepEqual(JSON.parse(harness.engine.http(request(token)).body!).access, {
    workspaces: ["staging"],
  });

  harness.restart();
  assert.deepEqual(harness.engine.prefetch(request(token)), []);
  assert.equal(harness.engine.http(request(token)).status, 200);
  // Without workspaces of its own, a token reaches them all.
  assert.deepEqual(JSON.parse(harness.engine.http(request(mint({}))).body!).access, {
    workspaces: ["*"],
  });

  // Each claim is checked, and so is the signature.
  for (const claims of [
    { exp: 999 },
    { nbf: 1_001 },
    { iss: "https://evil.test" },
    { aud: "team-2:p1.localhost:7777" },
    { aud: "team-1:p2.localhost:7777" },
    { aud: undefined },
    { sub: undefined },
  ]) {
    assert.equal(harness.engine.http(request(mint(claims))).status, 401, JSON.stringify(claims));
  }
  assert.equal(harness.engine.http(request(mint({ nbf: 1_000 }))).status, 200, "valid from now");
  assert.equal(harness.engine.http(request("not.a.token")).status, 401);
  // Signed by a key Studio didn't publish, under the id of one it did.
  const other = await studio();
  assert.equal(harness.engine.http(request(other.mint({ sub: "user-2" }))).status, 401);
  const [header, payload] = token.split(".");
  const altered = Buffer.from(JSON.stringify({ sub: "user-1", workspaces: ["*"] })).toString(
    "base64url",
  );
  assert.notEqual(payload, altered);
  const forged = `${header}.${altered}.${token.split(".")[2]}`;
  assert.equal(harness.engine.http(request(forged)).status, 401);
  // The same claims as a token that's been accepted, under another signature.
  const resigned = other.mint({ workspaces: ["staging"] });
  assert.equal(resigned.split(".").slice(0, 2).join("."), `${header}.${payload}`);
  assert.equal(harness.engine.http(request(resigned)).status, 401);

  // An unknown key is looked for again, but not straight away again.
  const rotated = mint({}, "k2");
  assert.deepEqual(harness.engine.prefetch(request(rotated)), [{ type: "url", url }]);
  harness.engine.fetched(url, 500, "");
  assert.deepEqual(harness.engine.prefetch(request(rotated)), []);
  assert.equal(harness.engine.http(request(rotated)).status, 401);
  harness.now += 1_000;
  assert.deepEqual(harness.engine.prefetch(request(rotated)), [{ type: "url", url }]);
  // What's held still works after a failed fetch.
  assert.equal(harness.engine.http(request(token)).status, 200);
});

test("a Studio token for the host alone is only taken by an engine set to take them", async () => {
  const { jwks, mint } = await studio();
  const url = "https://studio.test/.well-known/jwks.json";
  const status = (harness: Harness, token: string, host = "p1.localhost:7777") => {
    const request = {
      method: "GET",
      path: "/api/discover",
      query: {},
      headers: { authorization: `Bearer ${token}`, host },
      body: "",
    };
    if (harness.engine.prefetch(request).length > 0) harness.engine.fetched(url, 200, jwks);
    return harness.engine.http(request).status;
  };
  const alone = mint({ aud: "p1.localhost:7777" });
  const withTeam = mint({});

  // With no teams to go by, the host is all there is to match.
  const hosted = new Harness(true, { ...SECURE, studioUrl: "https://studio.test", studioHost: true });
  assert.equal(status(hosted, alone), 200);
  assert.equal(status(hosted, withTeam), 401, "whatever team it names");
  assert.equal(status(hosted, mint({ aud: "p2.localhost:7777" })), 401);
  assert.equal(status(hosted, alone, "p2.localhost:7777"), 401, "sent to another host");
  assert.equal(status(hosted, mint({ aud: "p1.localhost:7777", exp: 999 })), 401);

  // An engine that goes by teams doesn't take one.
  const teams = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  assert.equal(status(teams, withTeam), 200);
  assert.equal(status(teams, alone), 401);
  // Not even where the host could be read as a team and a host.
  assert.equal(status(teams, mint({ aud: "team-1:7777" }), "team-1:7777"), 401);
});

test("who did something is recorded with it", () => {
  const { harness, post, staging } = secured();
  const { token, externalId } = post("create_token", { name: "ci" });
  const who = { type: "token", externalId };
  const call = (name: string, body: object) =>
    as(harness, token, "POST", `/api/${name}`, body).body;

  const { runId, executionId } = call("submit_workflow", {
    workspaceId: staging,
    module: "test",
    target: "ok",
    arguments: [],
  });
  const topic = () =>
    as(harness, token, "GET", `/topics/workspaces/${staging}/runs/${runId}`).body;
  assert.deepEqual(topic().createdBy, who);
  call("cancel_execution", { workspaceId: staging, executionId });
  assert.deepEqual(topic().steps[`${runId}:1`].executions["1"].result.createdBy, who);
  call("rerun_step", { workspaceId: staging, stepId: `${runId}:1` });
  assert.deepEqual(topic().steps[`${runId}:1`].executions["2"].createdBy, who);

  call("publish_catalog", { workspaceId: staging, path: "a/b", argument: ["json", "1"] });
  const catalog = as(harness, token, "GET", `/topics/workspaces/${staging}/catalog`).body;
  assert.deepEqual(catalog["a/b"].createdBy, who);

  const workflow = as(harness, token, "GET", `/topics/workspaces/${staging}/workflows/test/ok`);
  assert.deepEqual(workflow.body.runs[runId].createdBy, who);
});

test("a topic socket opened with Studio's token is closed once the token expires", async () => {
  const { jwks, mint } = await studio();
  const harness = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  harness.engine.fetched("https://studio.test/.well-known/jwks.json", 200, jwks);
  const post = (name: string, body: unknown) =>
    as(harness, "super-token", "POST", `/api/${name}`, body).body;
  const staging = post("create_workspace", { name: "staging" }).id as string;
  topicSocket(harness, "t", mint({ workspaces: ["staging"], exp: 1_010 }));
  harness.engine.message("t", JSON.stringify([2, 1, `workspaces/${staging}/queue`]));
  const run = { workspaceId: staging, module: "test", target: "ok", arguments: [] };
  post("submit_workflow", run);
  const updates = () => harness.sent.filter((s) => s.conn === "t" && s.frame[0] === 3).length;
  assert.equal(updates(), 1);
  harness.restart();
  harness.now = 1_010_001;
  post("submit_workflow", run);
  assert.equal(updates(), 1);
  assert.deepEqual(harness.closes.map((c) => c.conn), ["t"]);
});

test("a Studio token's claims are read as UTF-8", async () => {
  const { jwks, mint } = await studio();
  const harness = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  harness.engine.fetched("https://studio.test/.well-known/jwks.json", 200, jwks);
  const staging = as(harness, "super-token", "POST", "/api/create_workspace", { name: "staging" })
    .body.id;
  const token = mint({ sub: "jöe-☃", workspaces: ["staging"] });
  const { runId } = as(harness, token, "POST", "/api/submit_workflow", {
    workspaceId: staging,
    module: "test",
    target: "ok",
    arguments: [],
  }).body;
  const topic = as(harness, token, "GET", `/topics/workspaces/${staging}/runs/${runId}`).body;
  assert.deepEqual(topic.createdBy, { type: "user", externalId: "jöe-☃" });
});

test("a browser at the root is sent to Studio, to find the project by its host", () => {
  const harness = new Harness(true, { studioUrl: "https://studio.test", project: "demo" });
  const open = (accept: string) =>
    harness.engine.http({
      method: "GET",
      path: "/",
      query: {},
      headers: { accept, host: "coflux.example.com:7777" },
      body: "",
    });
  const browser = open("text/html,application/xhtml+xml,*/*;q=0.8");
  assert.equal(browser.status, 302);
  assert.equal(
    browser.headers?.["location"],
    "https://studio.test/open?host=coflux.example.com%3A7777",
  );
  assert.equal(open("application/json").status, 401, "only a browser");
});

test("only the super token can rotate epochs or logs", async () => {
  const { jwks, mint } = await studio();
  const harness = new Harness(true, {
    ...SECURE,
    studioUrl: "https://studio.test",
    studioTeams: ["team-1"],
  });
  harness.engine.fetched("https://studio.test/.well-known/jwks.json", 200, jwks);
  const { token } = as(harness, "super-token", "POST", "/api/create_token", { name: "admin" }).body;
  // Each of these reaches every workspace, and still isn't enough.
  for (const other of [token, mint({})]) {
    assert.equal(as(harness, other, "GET", "/api/discover").body.access.workspaces[0], "*");
    for (const name of ["rotate_epoch", "rotate_logs"]) {
      assert.equal(as(harness, other, "POST", `/api/${name}`, {}).status, 403, name);
    }
  }
  for (const name of ["rotate_epoch", "rotate_logs"]) {
    assert.equal(as(harness, "super-token", "POST", `/api/${name}`, {}).status, 204, name);
  }
});

test("a host can tell some tokens won't be let in from the config alone, and never one that would be", async () => {
  const { jwks, mint } = await studio();
  const extra = { ...SECURE, studioUrl: "https://studio.test", studioTeams: ["team-1"] };
  const harness = new Harness(true, extra);
  const config = { ...CONFIG, requireAuth: true, superTokenHash: sha256("super-token"), ...extra };
  harness.engine.fetched("https://studio.test/.well-known/jwks.json", 200, jwks);
  const key = JSON.parse(jwks).keys[0].x as string;
  const post = (name: string, body: unknown) =>
    as(harness, "super-token", "POST", `/api/${name}`, body).body;
  const workspace = post("create_workspace", { name: "staging" }).id as string;
  const service = post("create_token", { name: "ci" });
  const revoked = post("create_token", { name: "gone" });
  post("revoke_token", { externalId: revoked.externalId });
  // A session that nothing ever connected to, and so has ended.
  const ended = post("create_session", { workspaceId: workspace }).sessionId as string;
  harness.advance(600_001);
  const session = post("create_session", { workspaceId: workspace }).sessionId as string;
  const elsewhere = new Harness(true, { ...extra, project: "p2" });
  const there = (name: string, body: unknown) =>
    as(elsewhere, "super-token", "POST", `/api/${name}`, body).body;
  const foreign = there("create_token", { name: "ci" }).token;
  const foreignSession = there("create_session", {
    workspaceId: there("create_workspace", { name: "staging" }).id,
  }).sessionId as string;
  const studioToken = mint({ workspaces: ["staging"] });
  const forged = (await studio()).mint({ workspaces: ["staging"] });

  const plausible = (token: string | null, studioKey: string | null = key) =>
    plausibleToken(config, token, { host: "p1.localhost:7777", now: harness.now, studioKey });
  const admitted = (token: string) => as(harness, token, "GET", "/topics/workspaces").status === 200;

  // Whatever the engine lets in, the host would have passed on.
  for (const token of ["super-token", service.token, session, studioToken]) {
    assert.equal(admitted(token), true);
    assert.equal(plausible(token), true);
  }
  assert.equal(studioKeyId(studioToken), "k1");
  assert.equal(studioKeyId(service.token), null);

  // Only the project knows that these won't do.
  for (const token of [revoked.token, ended]) {
    assert.equal(admitted(token), false);
    assert.equal(plausible(token), true);
  }

  // And these are turned away without asking it, as it would turn them away.
  const flipped = service.token.slice(0, -1) + (service.token.endsWith("0") ? "1" : "0");
  const refused: [string, string | null, (string | null)?][] = [
    ["no token", null],
    ["not the super token", "wrong"],
    ["another project's service token", foreign],
    ["a service token that's been altered", flipped],
    ["a service token that's too short", "cflx_abc"],
    ["another project's session's token", foreignSession],
    ["a session's token that's been altered", session.slice(0, -1) + (session.endsWith("0") ? "1" : "0")],
    ["one with its signature left off", session.slice(0, -16)],
    ["one that's made up", "abcdefghijkl.mnopqrstuvwxyzabcdefghij"],
    ["a Studio token that's expired", mint({ exp: 1 })],
    ["one that isn't valid yet", mint({ nbf: 5_000 })],
    ["one for another host", mint({ aud: "team-1:p2.localhost:7777" })],
    ["one for a team that isn't taken", mint({ aud: "team-2:p1.localhost:7777" })],
    ["one from somewhere else", mint({ iss: "https://elsewhere.test" })],
    ["one that names nobody", mint({ sub: null })],
    ["one signed with another key", forged],
    ["one whose key Studio doesn't have", mint({}, "k2"), null],
    ["one that isn't a token at all", "a.b.c"],
  ];
  for (const [what, token, studioKey] of refused) {
    assert.equal(plausible(token, studioKey === undefined ? key : studioKey), false, what);
    if (token !== null) assert.equal(admitted(token), false, what);
  }
  // Nothing's asked of a token where none is needed.
  const at = { host: undefined, now: 0, studioKey: null };
  assert.equal(plausibleToken({ ...config, requireAuth: false }, null, at), true);
  // And an engine with no secret has nothing to sign a session's token with,
  // so there's nothing to tell one by.
  const unsigned = new Harness(true);
  const open = as(unsigned, "super-token", "POST", "/api/create_session", {
    workspaceId: as(unsigned, "super-token", "POST", "/api/create_workspace", { name: "staging" }).body.id,
  }).body.sessionId as string;
  assert.equal(open.split(".")[1]!.length, session.split(".")[1]!.length - 16);
  assert.equal(as(unsigned, open, "GET", "/topics/workspaces").status, 200);
  assert.equal(plausibleToken({ ...config, secret: null }, "made.up", at), true);
});
