import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { test } from "node:test";
import { type Access, FULL_ACCESS } from "../../core/src/auth.ts";
import { migrations } from "../../core/src/schema.ts";
import {
  deleteSecret,
  resolveSecret,
  secretsTopic,
  setSecret,
} from "../../core/src/secrets.ts";
import { migrate } from "../../core/src/sql/migrate.ts";
import { State } from "../../core/src/state.ts";
import type { Topics } from "../../core/src/topics.ts";
import { NodeSql } from "../src/sql.ts";
import { Harness } from "./harness.ts";

function state(config: { secret?: string; project?: string } = { secret: "s", project: "p" }) {
  const sql = new NodeSql(":memory:");
  migrate(sql, migrations);
  const s = new State(
    {
      sql,
      now: () => 1_000_000_000,
      random: (bytes) => randomBytes(bytes),
      connections: () => [],
      dispatch: () => {},
    },
    { version: "0.0", apiVersion: "0.0", requireAuth: false, superTokenHash: null, ...config },
  );
  // Nothing here is subscribed to.
  s.topics = { touch() {} } as unknown as Topics;
  return s;
}

const set = (s: State, scope: string, name: string, value: string, access = FULL_ACCESS) =>
  setSecret(s, access, [scope], name, value);
const resolve = (s: State, workspace: string, name: string) => {
  const found = resolveSecret(s, workspace, name);
  return typeof found === "string" ? found : found.value;
};

test("a secret's value round-trips, and setting it again replaces it and bumps the version", () => {
  const s = state();
  const by: Access = { ...FULL_ACCESS, principal: { type: "user", externalId: "user-1" } };
  assert.deepEqual(set(s, "*", "api-key", "first", by), [{ workspaces: "*", version: 1 }]);
  assert.equal(resolve(s, "development", "api-key"), "first");
  assert.deepEqual(set(s, "*", "api-key", "second", by), [{ workspaces: "*", version: 2 }]);
  assert.equal(resolve(s, "development", "api-key"), "second");
  const listed = secretsTopic(s, ["*"]).full() as any;
  assert.deepEqual(Object.keys(listed), ["api-key@*"]);
  assert.equal(listed["api-key@*"].version, 2);
  assert.deepEqual(listed["api-key@*"].updatedBy, { type: "user", externalId: "user-1" });

  assert.deepEqual(deleteSecret(s, FULL_ACCESS, ["*"], "api-key"), ["*"]);
  assert.equal(deleteSecret(s, FULL_ACCESS, ["*"], "api-key"), "not_found");
  assert.equal(resolve(s, "development", "api-key"), "not_found");
});

test("the nearest scope's secret wins, by name rather than string prefix", () => {
  const s = state();
  set(s, "*", "key", "project-wide");
  set(s, "development/*", "key", "for-development");
  set(s, "development/joe/*", "key", "under-joe");
  set(s, "development/joe", "key", "for-joe");
  set(s, "production", "key", "for-production");

  assert.equal(resolve(s, "development/joe", "key"), "for-joe");
  assert.equal(resolve(s, "development/joe/feature", "key"), "under-joe");
  assert.equal(resolve(s, "development/sam", "key"), "for-development");
  assert.equal(resolve(s, "staging", "key"), "project-wide");
  assert.equal(resolve(s, "production", "key"), "for-production");
  // `development/*` doesn't select `development` itself.
  assert.equal(resolve(s, "development", "key"), "project-wide");
  assert.equal(resolve(s, "developments", "key"), "project-wide");

  set(s, "production", "prod-only", "x");
  assert.equal(resolve(s, "development/joe", "prod-only"), "not_found");
});

test("a secret's ciphertext is bound to its row and its project", () => {
  const s = state();
  set(s, "*", "a", "value-a");
  set(s, "*", "b", "value-b");
  s.sql.run(
    `UPDATE secret_versions SET (nonce, ciphertext) =
       (SELECT nonce, ciphertext FROM secret_versions WHERE name = 'a')
     WHERE name = 'b'`,
  );
  assert.equal(resolve(s, "x", "a"), "value-a");
  assert.equal(resolve(s, "x", "b"), "undecryptable");

  // The same database, served as another project.
  const other = new State(s.host, { ...s.config, project: "other" });
  other.topics = s.topics;
  assert.equal(resolve(other, "x", "a"), "undecryptable");
});

test("without an engine secret no secret can be stored or read", () => {
  const s = state({ project: "p" });
  assert.equal(set(s, "*", "x", "v"), "no_secret");
  assert.equal(resolve(s, "dev", "x"), "no_secret");
});

// Launchers

function fleet(launcher: Record<string, unknown>, secrets: Record<string, string>) {
  const harness = new Harness(false, {
    secret: "engine-secret",
    project: "p1",
    launcherTypes: ["kubernetes", "ecs"],
  });
  const { id: workspace } = harness.post("create_workspace", { name: "dev" });
  for (const [name, value] of Object.entries(secrets)) {
    harness.post("set_secret", { name, workspaces: ["*"], value });
  }
  const reply = harness.http({
    method: "POST",
    path: "/api/create_pool",
    query: {},
    headers: {},
    body: JSON.stringify({ workspaceId: workspace, poolName: "p", pool: { modules: ["test"], launcher } }),
  });
  assert.equal(reply.status, 204, reply.body ?? "");
  return { harness, workspace: workspace as string };
}

const launches = (harness: Harness): any[] =>
  harness.launcherCalls.filter((c) => c.type === "launch");

const failures = (harness: Harness, workspace: string) =>
  Object.values(harness.get(`workspaces/${workspace}/pools/p`).workers).map((w: any) => [
    w.startError,
    w.logs,
  ]);

test("a launcher is given the values of the secrets its config names", () => {
  const k8s = fleet(
    {
      type: "kubernetes",
      image: "worker",
      tokenSecret: "k8s-token",
      env: { PLAIN: "1" },
      envSecrets: { OPENAI_API_KEY: "openai" },
    },
    { "k8s-token": "bearer-xyz", openai: "sk-123" },
  );
  k8s.harness.submit(k8s.workspace);
  const [launch] = launches(k8s.harness);
  assert.equal(launch.launcher.token, "bearer-xyz");
  assert.deepEqual(launch.launcher.env, { PLAIN: "1", OPENAI_API_KEY: "sk-123" });
  // What's stored names the secrets, never their values.
  const pool = k8s.harness.get(`workspaces/${k8s.workspace}/pools/p`);
  assert.ok(!JSON.stringify(pool).includes("bearer-xyz"));

  const ecs = fleet(
    {
      type: "ecs",
      cluster: "c",
      taskDefinition: "t",
      region: "eu-west-1",
      credentialsSecret: "aws",
    },
    {
      aws: JSON.stringify({
        Version: 1,
        AccessKeyId: "AKIA1",
        SecretAccessKey: "s3cr3t",
        SessionToken: "tok",
      }),
    },
  );
  ecs.harness.submit(ecs.workspace);
  assert.deepEqual(launches(ecs.harness)[0].launcher.credentials, {
    accessKeyId: "AKIA1",
    secretAccessKey: "s3cr3t",
    sessionToken: "tok",
  });
});

test("a launch fails, without calling the launcher, when a secret has gone or can't be used", () => {
  const missing = fleet(
    { type: "kubernetes", image: "worker", tokenSecret: "k8s-token" },
    { "k8s-token": "bearer" },
  );
  missing.harness.post("delete_secret", { name: "k8s-token", workspaces: ["*"] });
  missing.harness.submit(missing.workspace);
  assert.deepEqual(launches(missing.harness), []);
  assert.deepEqual(failures(missing.harness, missing.workspace), [
    ["launch_secret_missing", "secret not found: k8s-token"],
  ]);

  const invalid = fleet(
    { type: "ecs", cluster: "c", taskDefinition: "t", region: "eu-west-1", credentialsSecret: "aws" },
    { aws: "plain text" },
  );
  invalid.harness.submit(invalid.workspace);
  assert.deepEqual(launches(invalid.harness), []);
  assert.deepEqual(failures(invalid.harness, invalid.workspace), [
    ["launch_secret_invalid", "secret can't be used: aws"],
  ]);
});
