// Service tokens, and what their grants let them reach: topics, operations,
// sockets and the data plane, until they're revoked.

import assert from "node:assert/strict";
import { test } from "node:test";
import { Harness } from "./harness.ts";
import { SECURE, as, secured, topicSocket } from "./scenarios.ts";

test("a token's grant limits the topics it can read, across losing memory", () => {
  const { harness, post, staging, production } = secured();
  const { token } = post("create_token", { name: "ci", workspaces: ["staging"] });
  const get = (path: string) => as(harness, token, "GET", `/topics/${path}`);

  assert.equal(get(`workspaces/${staging}/queue`).status, 200);
  assert.equal(get(`workspaces/${production}/queue`).status, 403);
  assert.equal(get(`workspaces/${production}/sessions`).status, 403);
  assert.deepEqual(Object.keys(get("workspaces").body), [staging]);
  // Through the API too.
  const submit = (workspaceId: string) =>
    as(harness, token, "POST", "/api/submit_workflow", {
      workspaceId,
      module: "test",
      target: "ok",
      arguments: [],
    }).status;
  assert.equal(submit(staging), 200);
  assert.equal(submit(production), 403);

  // Over a socket, whose grant is kept with it.
  const protocol = `bearer.${Buffer.from(token).toString("base64url")}, v1`;
  const upgrade = harness.engine.upgrade({
    method: "GET",
    path: "/topics",
    query: {},
    headers: { "sec-websocket-protocol": protocol },
    body: "",
  });
  assert.ok(upgrade.ok);
  harness.sockets.set("t", upgrade.attachment);
  harness.engine.opened("t", upgrade.attachment);
  const frames = (channel: number) =>
    harness.sent.filter((s) => s.conn === "t" && s.frame[1] === channel).map((s) => s.frame);
  harness.engine.message("t", JSON.stringify([2, 1, `workspaces/${production}/queue`]));
  assert.deepEqual(frames(1), [[0, 1, "forbidden"]]);
  harness.engine.message("t", JSON.stringify([2, 2, "workspaces"]));
  assert.deepEqual(Object.keys(frames(2)[0][2]), [staging]);

  harness.restart();
  harness.engine.message("t", JSON.stringify([2, 3, `workspaces/${production}/queue`]));
  assert.deepEqual(frames(3), [[0, 3, "forbidden"]]);
  // A workspace it can't see is left out of what it's sent.
  post("create_workspace", { name: "other" });
  const shown = frames(2).at(-1)!;
  assert.deepEqual(shown[0] === 2 ? Object.keys(shown[2]) : shown[2], [staging]);
});

test("a service token works until it's revoked, across losing memory", () => {
  const { harness, post } = secured();
  const created = post("create_token", { name: "deploy" });
  assert.match(created.token, /^cflx_[0-9a-f]{40}$/);
  const discover = () => as(harness, created.token, "GET", "/api/discover");
  assert.deepEqual(discover().body.access, { workspaces: ["*"] });
  harness.restart();
  assert.equal(discover().status, 200);
  // A token for another project isn't even looked up.
  const other = new Harness(true, { ...SECURE, project: "p2" });
  assert.equal(as(other, created.token, "GET", "/api/discover").status, 401);

  const { token: child } = as(harness, created.token, "POST", "/api/create_token", {
    workspaces: ["staging"],
  }).body;
  assert.deepEqual(as(harness, child, "GET", "/api/discover").body.access.workspaces, [
    "staging",
  ]);
  const wider = as(harness, child, "POST", "/api/create_token", { workspaces: ["*"] });
  assert.equal(wider.status, 403);
  const revoked = as(harness, "super-token", "POST", "/api/revoke_token", {
    externalId: created.externalId,
  });
  assert.equal(revoked.status, 204);
  assert.equal(discover().status, 401);
  assert.equal(Object.keys(as(harness, "super-token", "GET", "/topics/tokens").body).length, 1);
});

test("the telemetry grant is a token's workspaces, by id, and what a socket opened with it is closed by", () => {
  const { harness, post, staging, production } = secured();
  const grant = (token: string | null) => harness.engine.telemetryGrant(token, "p1.localhost:7777");
  const { token, externalId } = post("create_token", { name: "ci", workspaces: ["staging"] });
  const { sessionId } = post("create_session", { workspaceId: production });
  const lasting = { expiresAt: null, token: null };

  assert.deepEqual(grant("super-token"), { workspaces: "*", ...lasting });
  assert.deepEqual(grant(token), { workspaces: [staging], expiresAt: null, token: externalId });
  assert.deepEqual(grant(sessionId), { workspaces: [production], ...lasting });
  assert.equal(grant(null), null);
  assert.equal(grant("wrong"), null);
  harness.restart();
  assert.deepEqual(grant(sessionId), { workspaces: [production], ...lasting }, "after losing memory");

  // The host is told of a revoked token, for the sockets it holds itself.
  assert.deepEqual(harness.revokes, []);
  post("revoke_token", { externalId });
  assert.deepEqual(harness.revokes, [externalId]);
  assert.equal(grant(token), null);
});

test("a run's topics are only reached through its workspace, or one that inherits from it", () => {
  const { harness, post, staging, production } = secured();
  const dev = post("create_workspace", { name: "dev", baseId: production }).id as string;
  const { runId, executionId } = post("submit_workflow", {
    workspaceId: production,
    module: "test",
    target: "ok",
    arguments: [],
  });
  const paths = (workspace: string) => [
    `workspaces/${workspace}/runs/${runId}`,
    `workspaces/${workspace}/runs/${runId}/steps`,
    `workspaces/${workspace}/runs/${runId}/executions/${executionId}`,
    `workspaces/${workspace}/runs/${runId}/executions/${executionId}/groups/1`,
  ];
  const get = (token: string, path: string) => as(harness, token, "GET", `/topics/${path}`).status;
  for (const path of paths(dev).slice(0, 3)) assert.equal(get("super-token", path), 200, path);
  for (const path of paths(staging)) assert.equal(get("super-token", path), 404, path);

  // A grant has to cover where the run is, as well as where it's seen from.
  const { token: forStaging } = post("create_token", { workspaces: ["staging"] });
  const { token: forDev } = post("create_token", { workspaces: ["dev"] });
  for (const path of paths(staging)) assert.equal(get(forStaging, path), 404, path);
  for (const path of paths(dev)) assert.equal(get(forDev, path), 403, path);

  topicSocket(harness, "t", forDev);
  harness.engine.message("t", JSON.stringify([2, 1, paths(dev)[0]]));
  assert.deepEqual(harness.sent.filter((s) => s.conn === "t").map((s) => s.frame), [
    [0, 1, "forbidden"],
  ]);
});

test("an execution is only cancelled through a workspace that can see it, by a grant that covers it", () => {
  const { harness, post, staging, production } = secured();
  const dev = post("create_workspace", { name: "dev", baseId: production }).id as string;
  const { executionId } = post("submit_workflow", {
    workspaceId: production,
    module: "test",
    target: "ok",
    arguments: [],
  });
  const cancel = (token: string, workspaceId: string) =>
    as(harness, token, "POST", "/api/cancel_execution", { workspaceId, executionId }).status;
  const queued = () =>
    Object.keys(as(harness, "super-token", "GET", `/topics/workspaces/${production}/queue`).body);
  const { token: forDev } = post("create_token", { workspaces: ["dev"] });
  assert.equal(cancel("super-token", staging), 404);
  assert.equal(cancel(forDev, dev), 403);
  assert.deepEqual(queued(), [executionId]);
  assert.equal(cancel("super-token", dev), 200);
  assert.deepEqual(queued(), []);
});

test("a topic socket is closed when its token is revoked, across losing memory", () => {
  const { harness, post, staging } = secured();
  const { token, externalId } = post("create_token", { workspaces: ["staging"] });
  const { token: other } = post("create_token", { workspaces: ["staging"] });
  topicSocket(harness, "t", token);
  topicSocket(harness, "u", other);
  harness.engine.message("t", JSON.stringify([2, 1, `workspaces/${staging}/queue`]));
  const attachment = harness.sockets.get("t");
  harness.restart();
  assert.equal(as(harness, "super-token", "POST", "/api/revoke_token", { externalId }).status, 204);
  assert.deepEqual(harness.closes.map((c) => c.conn), ["t"]);
  // One that's somehow still open can't subscribe.
  harness.sockets.set("t", attachment);
  harness.restart();
  harness.engine.message("t", JSON.stringify([2, 2, `workspaces/${staging}/queue`]));
  assert.deepEqual(harness.closes.map((c) => c.conn), ["t", "t"]);
  assert.ok(!harness.sent.some((s) => s.conn === "t" && s.frame[1] === 2));
});

test("a token can hand on what its own grant contains, and no more", () => {
  const { harness, post } = secured();
  const { token: parent } = post("create_token", { name: "parent", workspaces: ["development/*"] });
  const create = (workspaces: unknown) =>
    as(harness, parent, "POST", "/api/create_token", { name: "child", workspaces });

  for (const scopes of [["development/*"], ["development/joe"], ["development/joe/*"]]) {
    assert.equal(create(scopes).status, 200, JSON.stringify(scopes));
  }
  const wider = [["*"], ["development"], ["production"], ["development-2/*"], ["development/joe", "production"]];
  for (const scopes of wider) {
    assert.equal(create(scopes).status, 403, JSON.stringify(scopes));
  }
  for (const scopes of [[""], [], "development/*"]) {
    assert.deepEqual(create(scopes).body, { error: "bad_request", details: { workspaces: "invalid" } });
  }
  // Asking for nothing in particular is asking for the creator's own.
  const { token: same } = create(null).body;
  assert.deepEqual(as(harness, same, "GET", "/api/discover").body.access.workspaces, ["development/*"]);
});

test("setting or deleting a secret takes a grant that contains every scope it names", () => {
  const { harness, post } = secured();
  const { token: development } = post("create_token", { workspaces: ["development/*"] });
  const { token: staging } = post("create_token", { workspaces: ["staging"] });
  const set = (token: string, ...workspaces: string[]) =>
    as(harness, token, "POST", "/api/set_secret", { name: "key", workspaces, value: "v" }).status;
  const remove = (token: string, ...workspaces: string[]) =>
    as(harness, token, "POST", "/api/delete_secret", { name: "key", workspaces }).status;

  assert.equal(set(development, "development/*"), 200);
  assert.equal(set(development, "development/joe"), 200);
  assert.equal(set(development, "development/joe/*"), 200);
  assert.equal(set(development, "*"), 403);
  assert.equal(set(development, "production"), 403);
  assert.equal(set(development, "development"), 403);
  // Holding a workspace isn't holding what's beneath it.
  assert.equal(set(staging, "staging"), 200);
  assert.equal(set(staging, "staging/*"), 403);
  assert.equal(set(staging, "staging/feature-1"), 403);

  // None is set unless all of them may be.
  post("set_secret", { name: "key", workspaces: ["production"], value: "p" });
  assert.equal(set(development, "development/joe", "production"), 403);
  const versions = () =>
    Object.fromEntries(
      Object.values(as(harness, "super-token", "GET", "/topics/secrets").body as Record<string, any>).map(
        (secret) => [secret.workspaces, secret.version],
      ),
    );
  assert.deepEqual(versions(), {
    "development/*": 1,
    "development/joe": 1,
    "development/joe/*": 1,
    staging: 1,
    production: 1,
  });
  assert.equal(remove(development, "development/joe", "production"), 403);
  assert.equal(remove(staging, "staging/*"), 403);
  assert.equal(remove(development, "development/joe"), 200);
  assert.equal(versions()["production"], 1);
  assert.equal(versions()["development/joe"], undefined);
});

test("a token is revoked by whoever created it, or by a grant of everything, and by nobody else", () => {
  const { harness, post } = secured();
  const { token: parent } = post("create_token", { name: "parent", workspaces: ["staging"] });
  const { token: other } = post("create_token", { name: "other", workspaces: ["staging"] });
  const create = (by: string) => as(harness, by, "POST", "/api/create_token", { name: "child" }).body;
  const revoke = (by: string, externalId: string) =>
    as(harness, by, "POST", "/api/revoke_token", { externalId }).status;
  const discover = (token: string) => as(harness, token, "GET", "/api/discover").status;
  const child = create(parent);
  const another = create(parent);

  // Settled runs going to cold storage leave tokens as they were.
  harness.rotate();
  harness.restart();
  assert.equal(revoke(other, child.externalId), 403);
  assert.equal(revoke(child.token, child.externalId), 403, "not even itself");
  assert.equal(discover(child.token), 200);
  assert.equal(revoke(parent, child.externalId), 204);
  assert.equal(discover(child.token), 401);
  assert.equal(revoke("super-token", another.externalId), 204);
  assert.equal(discover(another.token), 401);
  assert.equal(revoke("super-token", "missing"), 404);
});

test("without the engine's secret, no token or secret can be made", () => {
  const harness = new Harness(true, { project: "p1" });
  const post = (name: string, body: unknown) => as(harness, "super-token", "POST", `/api/${name}`, body);
  assert.equal(post("create_token", { name: "ci" }).status, 501);
  assert.equal(post("set_secret", { name: "key", workspaces: ["*"], value: "v" }).status, 400);
  // With it, a name has to be text, if it's given.
  const secured = new Harness(true, SECURE);
  const refused = as(secured, "super-token", "POST", "/api/create_token", { name: 1 });
  assert.deepEqual(refused.body, { error: "bad_request", details: { name: "invalid" } });
});
