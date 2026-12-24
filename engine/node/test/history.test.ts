import assert from "node:assert/strict";
import { createCipheriv, createDecipheriv, hkdfSync, randomBytes } from "node:crypto";
import { test } from "node:test";
import { migrate, migrations } from "@coflux/core";
import { NodeSql } from "../src/sql.ts";
import { Harness } from "./harness.ts";

// Configuration is kept as history: every change appends, and nothing already
// written changes, but for what the schema says may.
const TABLES: [string, string][] = [
  ["workspaces", "*"],
  ["workspace_versions", "*"],
  ["manifests", "*"],
  ["manifest_versions", "*"],
  ["pools", "workspace_id, name, created_at"],
  ["pool_versions", "*"],
  ["worker_states", "*"],
  ["secrets", "*"],
  ["secret_versions", "name, scope, version, created_at, created_by"],
];

function snapshot(sql: NodeSql): Set<string> {
  const rows = new Set<string>();
  for (const [table, columns] of TABLES) {
    for (const row of sql.all<object>(`SELECT ${columns} FROM ${table}`)) {
      rows.add(`${table} ${JSON.stringify({ ...row })}`);
    }
  }
  return rows;
}

// As plain objects, which is what they're compared with.
const rows = (sql: NodeSql, query: string) => sql.all<object>(query).map((row) => ({ ...row }));

const count = (sql: NodeSql, table: string) =>
  sql.get<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table}`)!.n;

test("configuration changes are appended, and leave what was there as it was", () => {
  const harness = new Harness(true, {
    secret: "engine-secret",
    project: "p1",
    launcherTypes: ["process"],
  });
  const superToken = { authorization: "Bearer super-token" };
  const { token } = harness.post("create_token", { name: "ci" }, superToken);
  const headers = { authorization: `Bearer ${token}` };
  const post = (name: string, body: unknown) => harness.post(name, body, headers);
  const get = (path: string) => {
    const reply = harness.http({ method: "GET", path: `/topics/${path}`, query: {}, headers, body: "" });
    return JSON.parse(reply.body!);
  };

  let before = snapshot(harness.sql);
  const step = (name: string, body: unknown) => {
    const reply = post(name, body);
    const after = snapshot(harness.sql);
    for (const row of before) assert.ok(after.has(row), `${name} changed ${row}`);
    before = after;
    return reply;
  };

  const { id: a } = step("create_workspace", { name: "a" });
  const { id: b } = step("create_workspace", { name: "b", baseId: a });
  step("update_workspace", { workspaceId: b, name: "b2" });
  step("update_workspace", { workspaceId: b, name: "b2" });
  step("pause_workspace", { workspaceId: b });
  step("resume_workspace", { workspaceId: b });

  const WORKFLOW = { parameters: [], waitFor: [], delayMs: 0 };
  step("register_manifests", { workspaceId: a, manifests: { m: { w: WORKFLOW } } });
  step("register_manifests", { workspaceId: a, manifests: { m: { w: WORKFLOW } } });
  step("archive_module", { workspaceId: a, moduleName: "m" });
  step("archive_module", { workspaceId: a, moduleName: "m" });
  step("register_manifests", { workspaceId: a, manifests: { m: { w: WORKFLOW } } });

  const pool = { modules: ["m"], launcher: { type: "process", directory: "/tmp" } };
  step("create_pool", { workspaceId: a, poolName: "p", pool });
  step("update_pool", { workspaceId: a, poolName: "p", pool: { maxWorkers: 2 } });
  step("disable_pool", { workspaceId: a, poolName: "p" });
  step("disable_pool", { workspaceId: a, poolName: "p" });
  step("update_pool", { workspaceId: a, poolName: "p", pool: null });
  step("create_pool", { workspaceId: a, poolName: "p", pool });

  // A secret's earlier values are the exception: they're cleared.
  step("set_secrets", { workspaces: ["a"], values: { "k": "one" } });
  step("set_secrets", { workspaces: ["a"], values: { "k": "two" } });
  const values = () =>
    harness.sql
      .all<{ version: number; ciphertext: Uint8Array | null }>(
        "SELECT version, ciphertext FROM secret_versions ORDER BY version",
      )
      .map((row) => [row.version, row.ciphertext !== null]);
  assert.deepEqual(values(), [
    [1, false],
    [2, true],
  ]);
  step("delete_secret", { name: "k", workspaces: ["a"] });
  assert.deepEqual(values(), [
    [1, false],
    [2, false],
    [3, false],
  ]);
  assert.deepEqual(get("secrets"), {});
  step("set_secrets", { workspaces: ["a"], values: { "k": "three" } });
  assert.equal(get("secrets")["k@a"].version, 4);

  // Archiving keeps the name, and frees it for another.
  step("archive_workspace", { workspaceId: b });
  const { id: c } = step("create_workspace", { name: "b2" });
  assert.ok(c);

  assert.equal(count(harness.sql, "workspace_versions"), 7);
  assert.equal(count(harness.sql, "manifest_versions"), 3);
  // (Disabling it isn't a version, and disabling it again changes nothing.)
  assert.equal(count(harness.sql, "pool_versions"), 4);
  assert.equal(count(harness.sql, "pool_states"), 1);
  assert.deepEqual(
    rows(harness.sql, "SELECT version, name, state FROM workspace_versions WHERE workspace_id = 2"),
    [
      { version: 1, name: "b", state: 0 },
      { version: 2, name: "b2", state: 0 },
      { version: 3, name: "b2", state: 1 },
      { version: 4, name: "b2", state: 0 },
      { version: 5, name: "b2", state: 2 },
    ],
  );
  const creators = harness.sql.all<{ created_by: string | null }>(
    "SELECT DISTINCT created_by FROM workspace_versions",
  );
  assert.equal(creators.length, 1);
  assert.ok(creators[0]!.created_by, "who made each change");

  // As it reads after losing memory.
  harness.restart();
  const workspaces = get("workspaces");
  assert.deepEqual(
    Object.fromEntries(Object.entries(workspaces).map(([id, w]: [string, any]) => [id, [w.name, w.state]])),
    { [a]: ["a", "active"], [b]: ["b2", "archived"], [c]: ["b2", "active"] },
  );
  assert.deepEqual(Object.keys(get(`workspaces/${a}/manifests`)), ["m"]);
  const { pool: shown } = get(`workspaces/${a}/pools/p`);
  assert.equal(shown.state, "active");
  assert.equal(shown.maxWorkers, undefined, "a pool made again starts afresh");
});

test("a database from before configuration was kept as history is brought over", () => {
  const sql = new NodeSql(":memory:");
  // As it was before migration 16.
  migrate(sql, migrations.slice(0, 15));
  sql.run(
    `INSERT INTO workspaces (id, external_id, name, base_id, state, created_at) VALUES
     (1, 'W1', 'prod', NULL, 0, 10), (2, 'W2', 'dev#W2', 1, 2, 20), (3, 'W3', 'dev', 1, 1, 30),
     (4, 'W4', 'W1', NULL, 0, 35)`,
  );
  sql.run(
    `INSERT INTO manifests (workspace_id, module, targets, created_at) VALUES (1, 'm', '{}', 40)`,
  );
  sql.run(
    `INSERT INTO pools (workspace_id, name, definition, disabled, updated_at, updated_by, launches)
     VALUES (1, 'p', '{"modules":[]}', 1, 50, '{"type":"token","externalId":"T1"}', '{"failures":2}')`,
  );
  sql.run(
    `INSERT INTO workers (id, external_id, workspace_id, pool, state, created_at) VALUES
     (1, 'w1', 1, 'p', 0, 60), (2, 'w2', 1, 'p', 2, 70)`,
  );
  sql.run(
    `INSERT INTO secrets (name, scope, version, nonce, ciphertext, created_at, updated_at, updated_by)
     VALUES ('k', '*', 3, x'00', x'01', 80, 90, NULL)`,
  );
  migrate(sql, migrations);

  assert.deepEqual(rows(sql, "SELECT * FROM workspaces"), [
    { id: 1, external_id: "W1", name: "#W1", base_id: null, created_at: 10 },
    { id: 2, external_id: "W2", name: "#W2", base_id: null, created_at: 20 },
    { id: 3, external_id: "W3", name: "#W3", base_id: null, created_at: 30 },
    { id: 4, external_id: "W4", name: "#W4", base_id: null, created_at: 35 },
  ]);
  assert.deepEqual(rows(sql, "SELECT * FROM workspace_versions"), [
    { workspace_id: 1, version: 1, name: "prod", base_id: null, state: 0, created_at: 10, created_by: null },
    { workspace_id: 2, version: 1, name: "dev", base_id: 1, state: 2, created_at: 20, created_by: null },
    { workspace_id: 3, version: 1, name: "dev", base_id: 1, state: 1, created_at: 30, created_by: null },
    { workspace_id: 4, version: 1, name: "W1", base_id: null, state: 0, created_at: 35, created_by: null },
  ]);
  assert.deepEqual(rows(sql, "SELECT * FROM manifests"), [{ workspace_id: 1, module: "m", created_at: 40 }]);
  assert.deepEqual(rows(sql, "SELECT * FROM manifest_versions"), [
    { workspace_id: 1, module: "m", version: 1, targets: "{}", created_at: 40, created_by: null },
  ]);
  assert.deepEqual(rows(sql, "SELECT * FROM pools"), [
    { workspace_id: 1, name: "p", launches: '{"failures":2}', created_at: 50 },
  ]);
  assert.deepEqual(rows(sql, "SELECT * FROM pool_versions"), [
    {
      workspace_id: 1,
      name: "p",
      version: 1,
      definition: '{"modules":[]}',
      created_at: 50,
      created_by: '{"type":"token","externalId":"T1"}',
      restored: null,
    },
  ]);
  // It was disabled, which is now a time it was, at the version it came over as.
  assert.deepEqual(rows(sql, "SELECT * FROM pool_states"), [
    {
      id: 1,
      workspace_id: 1,
      name: "p",
      pool_version: 1,
      state: 1,
      created_at: 50,
      created_by: '{"type":"token","externalId":"T1"}',
    },
  ]);
  assert.deepEqual(rows(sql, "SELECT * FROM worker_states"), [
    { worker_id: 2, version: 1, state: 2, reason: null, created_at: 70, created_by: null },
  ]);
  assert.ok(!sql.all("PRAGMA table_info(workers)").some((c: any) => c.name === "state"));
  assert.deepEqual(rows(sql, "SELECT * FROM secrets"), [{ name: "k", scope: "*", created_at: 80 }]);
  assert.deepEqual(
    rows(sql, "SELECT name, scope, version, hex(nonce) AS nonce, hex(ciphertext) AS c, created_at FROM secret_versions"),
    [{ name: "k", scope: "*", version: 3, nonce: "00", c: "01", created_at: 90 }],
  );
  assert.deepEqual(sql.all("PRAGMA foreign_key_check"), []);
});

test("a worker from before it kept its pool's version is from the version there was when it was launched", () => {
  const sql = new NodeSql(":memory:");
  // As it was while each worker had a copy of its pool's launcher.
  const at = migrations.findIndex((migration) => migration.includes("ADD COLUMN pool_version"));
  migrate(sql, migrations.slice(0, at));
  sql.run(
    "INSERT INTO workspaces (id, external_id, name, base_id, created_at) VALUES (1, 'W1', '#W1', NULL, 10)",
  );
  sql.run("INSERT INTO pools (workspace_id, name, created_at) VALUES (1, 'p', 100)");
  const launcher = (directory: string) => ({ type: "process", directory });
  const version = (number: number, directory: string | null, createdAt: number) =>
    sql.run(
      `INSERT INTO pool_versions (workspace_id, name, version, definition, disabled, created_at)
       VALUES (1, 'p', ?, ?, 0, ?)`,
      number,
      directory && JSON.stringify({ modules: ["test"], launcher: launcher(directory) }),
      createdAt,
    );
  version(1, "/a", 100);
  version(2, "/b", 200);
  // Deleted, and then made again.
  version(3, null, 300);
  version(4, "/c", 400);
  const worker = (id: number, pool: string, directory: string, createdAt: number, live = false) =>
    sql.run(
      `INSERT INTO workers (id, external_id, workspace_id, pool, launcher, data, deactivated_at, created_at)
       VALUES (?, ?, 1, ?, ?, '{"pid":1}', ?, ?)`,
      id,
      `w${id}`,
      pool,
      JSON.stringify(launcher(directory)),
      live ? null : createdAt + 1,
      createdAt,
    );
  worker(1, "p", "/a", 150);
  // Launched as the pool was changed, and still going.
  worker(2, "p", "/b", 200, true);
  worker(3, "p", "/b", 299);
  worker(4, "p", "/c", 450);
  // Before any version there is, and of a pool there's nothing of.
  worker(5, "p", "/a", 50);
  worker(6, "gone", "/a", 150);
  migrate(sql, migrations);

  assert.deepEqual(rows(sql, "SELECT id, pool_version FROM workers ORDER BY id"), [
    { id: 1, pool_version: 1 },
    { id: 2, pool_version: 2 },
    { id: 3, pool_version: 2 },
    { id: 4, pool_version: 4 },
    { id: 5, pool_version: null },
    { id: 6, pool_version: null },
  ]);
  assert.ok(!sql.all("PRAGMA table_info(workers)").some((c: any) => c.name === "launcher"));

  // The one still going is stopped through its version's launcher, the pool
  // having moved on.
  const harness = new Harness(false, { launcherTypes: ["process"] }, sql);
  harness.advance(0);
  const asked = harness.launcherCalls.filter((call: any) => call.worker === "w2") as any[];
  assert.ok(asked.length > 0);
  assert.ok(asked.every((call) => call.launcher.directory === "/b"));
});

// Sealed as the engine seals one, for a database it didn't write.
const KEY = Buffer.from(hkdfSync("sha256", "engine-secret", "coflux-secrets", "aes-256-gcm", 32));
const aad = (scope: string, name: string, version: number) =>
  Buffer.from(["coflux", "secret", "p1", scope, name, version].join("\n"));

test("a secret set before migration 16 still decrypts, and setting it again clears it", () => {
  const sql = new NodeSql(":memory:");
  migrate(sql, migrations.slice(0, 15));
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", KEY, nonce).setAAD(aad("*", "k", 3));
  const sealed = Buffer.concat([cipher.update("before"), cipher.final(), cipher.getAuthTag()]);
  sql.run(
    `INSERT INTO secrets (name, scope, version, nonce, ciphertext, created_at, updated_at, updated_by)
     VALUES ('k', '*', 3, ?, ?, 80, 90, NULL)`,
    nonce,
    sealed,
  );
  const harness = new Harness(false, { secret: "engine-secret", project: "p1" }, sql);
  const open = () =>
    sql
      .all<{ version: number; nonce: Uint8Array; ciphertext: Uint8Array }>(
        "SELECT version, nonce, ciphertext FROM secret_versions WHERE ciphertext IS NOT NULL",
      )
      .map((row) => {
        const value = Buffer.from(row.ciphertext);
        const decipher = createDecipheriv("aes-256-gcm", KEY, Buffer.from(row.nonce));
        decipher.setAAD(aad("*", "k", row.version)).setAuthTag(value.subarray(-16));
        return [row.version, Buffer.concat([decipher.update(value.subarray(0, -16)), decipher.final()]).toString()];
      });
  assert.deepEqual(open(), [[3, "before"]]);

  harness.post("set_secrets", { workspaces: ["*"], values: { "k": "after" } });
  assert.deepEqual(open(), [[4, "after"]]);
  assert.equal(count(sql, "secret_versions"), 2);
  assert.equal(harness.get("secrets")["k@*"].version, 4);
});
