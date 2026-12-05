// Bringing a project over from the Elixir server: what it left on disk,
// migrated as the engine starts on it, and read back.
//
// The fixtures are what Elixir itself wrote. `elixir-0.12.sql` is from 0.12.0,
// the last release (see its header). `elixir-main/` has projects from the e2e
// suite run against the unreleased Elixir on main, by the project ids they had,
// as secrets are bound to them: test-0ca263be9936 has a pool, its workers and a
// secret; test-34b4414a6a20 the catalog, with an execution suspended on a path;
// test-c591a9d261b0 spawned workflows; test-a5bd4341bdc9 an execution a worker
// was running; test-28abea07dfef logs, over two epochs.

import assert from "node:assert/strict";
import { createDecipheriv, createHash, createHmac, hkdfSync } from "node:crypto";
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync } from "node:fs";
import { request } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { migrateProject, needsMigration } from "../src/migrate/index.ts";
import { start } from "../src/server.ts";

const SECRET = "test-secret";
const PROJECT = "live";
const RANDOM = "0123456789abcdef0123456789abcdef";
const FIXTURES = fileURLToPath(new URL("fixtures/", import.meta.url));
const OPTIONS = { retentionMs: null, now: 1_800_000_000_000 };

// A database from a dump, whose rows are in table order rather than the order
// they were made.
function restore(path: string, sql: string): void {
  mkdirSync(dirname(path), { recursive: true });
  const db = new DatabaseSync(path, { enableForeignKeyConstraints: false });
  db.exec(sql);
  db.close();
}

function edit(path: string, sql: string): void {
  const db = new DatabaseSync(path, { enableForeignKeyConstraints: false });
  db.exec(sql);
  db.close();
}

function query<T>(path: string, sql: string, ...params: (string | number)[]): T[] {
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    // As plain objects, which rows aren't, for comparing.
    return db.prepare(sql).all(...params).map((row) => ({ ...row })) as T[];
  } finally {
    db.close();
  }
}

// 0.12.0's project, as its active epoch.
function elixirProject() {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-migrate-"));
  const dir = join(dataDir, "projects", PROJECT);
  restore(join(dir, "orchestration.sqlite"), readFileSync(join(FIXTURES, "elixir-0.12.sql"), "utf8"));
  return { dataDir, dir };
}

// One of main's projects, every file it had.
function mainProject(id: string): string {
  const dir = join(mkdtempSync(join(tmpdir(), "coflux-migrate-")), "projects", id);
  const source = join(FIXTURES, "elixir-main", id);
  const schema = readFileSync(join(FIXTURES, "elixir-main", "orchestration-schema.sql"), "utf8");
  const files = (from: string): string[] =>
    readdirSync(from, { withFileTypes: true }).flatMap((entry) =>
      entry.isDirectory() ? files(join(from, entry.name)) : [join(from, entry.name)],
    );
  for (const file of files(source)) {
    const path = relative(source, file).replace(/\.sql$/, ".sqlite");
    const rows = readFileSync(file, "utf8");
    restore(join(dir, path), path === "orchestration.sqlite" ? `${schema}\n${rows}` : rows);
  }
  return dir;
}

// Signed as both servers sign a service token: with a key for the project.
function serviceToken(): string {
  const key = createHmac("sha256", SECRET).update(PROJECT).digest();
  return `cflx_${RANDOM}${createHmac("sha256", key).update(RANDOM).digest("hex").slice(0, 8)}`;
}

async function serve(dataDir: string) {
  const log = console.log;
  console.log = () => {};
  try {
    const { server, stop } = await start({
      port: 0,
      dataDir,
      routing: { project: null, publicHost: "%.localhost" },
      engine: {
        version: "0.1.0",
        apiVersion: "0.1",
        requireAuth: true,
        superTokenHash: null,
        secret: SECRET,
      },
      telemetry: { retentionMs: null },
      allowOrigins: [],
      cliPath: "coflux",
    });
    return { port: (server.address() as AddressInfo).port, stop };
  } finally {
    console.log = log;
  }
}

function topic(port: number, path: string, token = serviceToken()): Promise<{ status: number; value: any }> {
  return new Promise((resolve, reject) => {
    request(
      {
        host: "127.0.0.1",
        port,
        path: `/topics/${path}`,
        headers: { host: `${PROJECT}.localhost`, authorization: `Bearer ${token}` },
        agent: false,
      },
      (response) => {
        let body = "";
        response.on("data", (chunk) => (body += chunk));
        response.on("end", () => resolve({ status: response.statusCode!, value: body && JSON.parse(body) }));
      },
    )
      .on("error", reject)
      .end();
  });
}

type ExecutionRow = { run: string; step: number; attempt: number; kind: string | null; result: string | null };

function executions(dir: string): ExecutionRow[] {
  return query<ExecutionRow>(
    join(dir, "engine.sqlite"),
    `SELECT r.external_id AS run, e.step, e.attempt, e.completion_kind AS kind, e.result
     FROM executions e JOIN runs r ON r.id = e.run_id ORDER BY r.external_id, e.step, e.attempt`,
  );
}

const execution = (dir: string, run: string, step: number, attempt = 1) =>
  executions(dir).find((e) => e.run === run && e.step === step && e.attempt === attempt)!;

test("a project from 0.12 is migrated as the engine starts, and served", async () => {
  const { dataDir, dir } = elixirProject();
  assert.equal(needsMigration(dir), true);
  const { port, stop } = await serve(dataDir);
  try {
    // Its own token still works, signed and hashed as it was.
    const workspaces = await topic(port, "workspaces");
    assert.equal(workspaces.status, 200);
    const [workspace] = Object.entries(workspaces.value as Record<string, { name: string }>).find(
      ([, w]) => w.name === "main",
    )!;
    assert.equal((await topic(port, "workspaces", "cflx_0000")).status, 401);

    // A finished run, with what its steps returned.
    const run = (await topic(port, `workspaces/${workspace}/runs/R9KP`)).value;
    assert.equal(run.steps["R9KP:1"].target, "compute");
    const square = run.steps["R9KP:2"];
    assert.deepEqual(square.executions["1"].result.value.data, 9);
    assert.equal(square.executions["1"].completion.kind, "succeeded");

    // Work that hadn't finished: one queued, and one waiting on its input.
    const queue = (await topic(port, `workspaces/${workspace}/queue`)).value;
    assert.deepEqual(Object.keys(queue).sort(), ["R5y6:1:1", "RbYr:1:2"]);
    assert.deepEqual(
      queue["RbYr:1:2"].dependencies.map((d: { type: string }) => d.type),
      ["input"],
    );
    const input = (await topic(port, "inputs/RbYr/i1")).value;
    assert.equal(input.template, "Value for {thing}?");
    assert.equal(input.response, null);
    assert.equal(input.active, true);
  } finally {
    stop();
  }

  // What the Elixir server left is still there, and the engine's database is
  // what says the project's been migrated, so it isn't again.
  assert.ok(existsSync(join(dir, "orchestration.sqlite")));
  assert.equal(needsMigration(dir), false);
  assert.deepEqual(readdirSync(dir).filter((f) => f.endsWith(".migrating")), []);
  const again = await serve(dataDir);
  try {
    const workspaces = await topic(again.port, "workspaces");
    assert.equal(Object.keys(workspaces.value).length, 1);
  } finally {
    again.stop();
  }
});

test("the cache carries over, keyed as the engine keys it", () => {
  const { dir } = elixirProject();
  const report = migrateProject(dir, OPTIONS);
  assert.equal(report.runs, 3);
  assert.deepEqual(report.failed, []);
  assert.equal(report.tokens, 1);
  const engine = join(dir, "engine.sqlite");
  const [step] = query<{ options: string }>(
    engine,
    "SELECT s.options FROM steps s JOIN runs r ON r.id = s.run_id WHERE r.external_id = 'R9KP' AND s.number = 2",
  );
  const { cacheKey } = JSON.parse(step!.options) as { cacheKey: string };
  // As `buildKey` makes it for square(3): the target, no version, and the one
  // argument.
  const expected = createHash("sha256")
    .update(JSON.stringify(["flows:square", null, [1, 3, []]]))
    .digest("hex");
  assert.equal(cacheKey, expected);
  const entries = query<{ execution: string }>(engine, "SELECT execution FROM cache_entries WHERE cache_key = ?", cacheKey);
  assert.deepEqual(entries, [{ execution: "R9KP:2:1" }]);
});

test("a result recorded before the worker was lost stands, as the engine has it", () => {
  const { dir } = elixirProject();
  // Abandoned, with the value it had already reported.
  edit(
    join(dir, "orchestration.sqlite"),
    `UPDATE completions SET kind = 2 WHERE execution_id = (
       SELECT e.id FROM executions e JOIN steps s ON s.id = e.step_id
       JOIN runs r ON r.id = s.run_id WHERE r.external_id = 'R9KP' AND s.number = 2)`,
  );
  migrateProject(dir, OPTIONS);
  const square = execution(dir, "R9KP", 2);
  assert.equal(square.kind, "succeeded");
  assert.equal(JSON.parse(square.result!).type, "value");
  assert.equal(query(join(dir, "engine.sqlite"), "SELECT * FROM cache_entries").length, 1);
});

test("an input's prefill is decoded, as the engine keeps it", () => {
  const { dir } = elixirProject();
  edit(join(dir, "orchestration.sqlite"), `UPDATE inputs SET initial = '{"amount":1}'`);
  migrateProject(dir, OPTIONS);
  const [input] = query<{ details: string }>(join(dir, "engine.sqlite"), "SELECT details FROM inputs");
  assert.deepEqual(JSON.parse(input!.details).initial, { amount: 1 });
});

test("an epoch rotated before 0.12 is read, and what rotation left unfinished is ended", () => {
  const { dir } = elixirProject();
  // 0.12 never brought rotated epochs up to date, so one from before
  // orchestration migration 4 still has a result and completion in one row,
  // with a type for the kind. This undoes migration 4's split.
  const archive = join(dir, "orchestration", "20250101_0001.sqlite");
  restore(archive, readFileSync(join(FIXTURES, "elixir-0.12.sql"), "utf8"));
  edit(
    archive,
    `CREATE TABLE results_old (
       execution_id INTEGER PRIMARY KEY, type INTEGER NOT NULL, error_id INTEGER, value_id INTEGER,
       successor_id INTEGER, successor_ref_id INTEGER, retryable INTEGER,
       created_at INTEGER NOT NULL, created_by INTEGER) STRICT;
     INSERT INTO results_old
       SELECT c.execution_id,
         CASE c.kind WHEN 1 THEN 0 WHEN 0 THEN 1 WHEN 2 THEN 2 WHEN 5 THEN 3 WHEN 8 THEN 4
           WHEN 9 THEN 5 WHEN 6 THEN 6 WHEN 10 THEN 7 WHEN 4 THEN 8 WHEN 7 THEN 9 END,
         r.error_id, r.value_id, c.successor_id, c.successor_ref_id, r.retryable, c.created_at,
         c.created_by
       FROM completions c LEFT JOIN results r ON r.execution_id = c.execution_id;
     DROP TABLE results;
     DROP TABLE completions;
     ALTER TABLE results_old RENAME TO results;`,
  );
  // The active epoch has only the run rotation carried forward.
  edit(join(dir, "orchestration.sqlite"), "DELETE FROM runs WHERE external_id IN ('R9KP', 'R5y6')");

  const report = migrateProject(dir, OPTIONS);
  assert.deepEqual(report.failed, []);
  assert.equal(report.runs, 3);
  // From the old epoch: a finished run as it was, and one that was queued,
  // which Elixir would never have run.
  const square = execution(dir, "R9KP", 2);
  assert.equal(square.kind, "succeeded");
  assert.equal(JSON.parse(square.result!).value.data, 9);
  const queued = execution(dir, "R5y6", 1);
  assert.equal(queued.kind, "abandoned");
  assert.equal(report.stranded, 1);
  // From the active one: still waiting on its input.
  assert.equal(execution(dir, "RbYr", 1, 2).kind, null);
  const waits = query<{ dependency: string }>(join(dir, "engine.sqlite"), "SELECT dependency FROM execution_waits");
  assert.deepEqual(waits, [{ dependency: "RbYr/i1" }]);
});

test("main's shape: a pool, its workers and a secret", () => {
  const id = "test-0ca263be9936";
  const dir = mainProject(id);
  // A launcher that says not to use TLS, which a false is how it says.
  edit(join(dir, "orchestration.sqlite"), `UPDATE launchers SET config = json_set(config, '$.server_secure', json('false'))`);
  const report = migrateProject(dir, OPTIONS);
  assert.deepEqual(report.failed, []);
  assert.equal(report.secrets, 1);
  assert.equal(report.workers, 3);
  const engine = join(dir, "engine.sqlite");

  const [pool] = query<{ name: string; definition: string }>(engine, "SELECT name, definition FROM pool_versions");
  assert.equal(pool!.name, "lambda-pool");
  const definition = JSON.parse(pool!.definition);
  const { launcher } = definition;
  assert.equal(launcher.type, "lambda");
  // Kept as saving it would keep it: by its current name, and in order, so that
  // saving it again as it is isn't a change.
  assert.equal(launcher.engineSecure, false);
  assert.ok(!("serverSecure" in launcher));
  for (const value of [definition, launcher]) {
    assert.deepEqual(Object.keys(value), Object.keys(value).sort());
  }

  const workers = query<{ deactivated_at: number | null; error: string | null; pool_version: number | null }>(
    engine,
    "SELECT deactivated_at, error, pool_version FROM workers ORDER BY id",
  );
  assert.ok(workers.every((w) => w.deactivated_at !== null));
  assert.deepEqual(workers.map((w) => w.error).sort(), ["launch_throttled", "launch_throttled", null].sort());
  // Each is from the pool as it was when it was launched, which is the only
  // way it's been.
  assert.deepEqual(workers.map((w) => w.pool_version), [1, 1, 1]);

  // Encrypted the same way, and bound to the same project, scope, name and
  // version, so it decrypts as it is.
  const [secret] = query<{ name: string; scope: string; version: number; nonce: Uint8Array; ciphertext: Uint8Array }>(
    engine,
    "SELECT * FROM secret_versions",
  );
  const key = Buffer.from(hkdfSync("sha256", SECRET, "coflux-secrets", "aes-256-gcm", 32));
  const sealed = Buffer.from(secret!.ciphertext);
  const decipher = createDecipheriv("aes-256-gcm", key, secret!.nonce);
  decipher.setAAD(Buffer.from(["coflux", "secret", id, secret!.scope, secret!.name, secret!.version].join("\n")));
  decipher.setAuthTag(sealed.subarray(-16));
  assert.ok(Buffer.concat([decipher.update(sealed.subarray(0, -16)), decipher.final()]).length > 0);
});

test("main's shape: configuration's history, from each epoch, each change once", () => {
  const dir = mainProject("test-0ca263be9936");
  const active = join(dir, "orchestration.sqlite");
  const T = 1795277794916;
  edit(
    active,
    `INSERT INTO principals (id, user_external_id) VALUES (1, 'U1');
     INSERT INTO workspace_names VALUES (1, 'staging', ${T + 100}, 1);
     INSERT INTO workspace_states VALUES (1, 1, ${T + 200}, 1);
     INSERT INTO workspace_states VALUES (1, 0, ${T + 300}, NULL);
     INSERT INTO workspace_manifests VALUES (1, 'test', NULL, ${T + 400}, 1);
     INSERT INTO workspace_manifests VALUES (1, 'test', 1, ${T + 500}, 1);
     INSERT INTO workspace_manifests VALUES (1, 'test', 1, ${T + 600}, 1);
     INSERT INTO pool_states VALUES ('lambda-pool', 1, 1, ${T + 700}, 1);
     INSERT INTO pools VALUES (2, 'PTN2', 1, 'lambda-pool', NULL, ${T + 800}, 1);
     INSERT INTO pools VALUES (3, 'PTN3', 1, 'lambda-pool', 1, ${T + 900}, 1);`,
  );
  // Rotated, as main rotates: the active epoch has the latest of each, but for
  // pools and their states, which it has all of.
  mkdirSync(join(dir, "orchestration"));
  copyFileSync(active, join(dir, "orchestration", "1.sqlite"));
  edit(
    active,
    ["workspace_names", "workspace_states", "workspace_manifests"]
      .map(
        (table) =>
          `DELETE FROM ${table} WHERE rowid != (SELECT rowid FROM ${table} ORDER BY created_at DESC LIMIT 1);`,
      )
      .join("\n"),
  );
  const report = migrateProject(dir, OPTIONS);
  assert.deepEqual(report.failed, []);
  assert.equal(report.manifests, 1);
  assert.deepEqual(report.pools, ["WF2j/lambda-pool"]);
  const engine = join(dir, "engine.sqlite");
  const U1 = JSON.stringify({ type: "user", externalId: "U1" });

  assert.deepEqual(query(engine, "SELECT version, name, state, created_at, created_by FROM workspace_versions"), [
    { version: 1, name: "default", state: 0, created_at: T, created_by: null },
    { version: 2, name: "staging", state: 0, created_at: T + 100, created_by: U1 },
    { version: 3, name: "staging", state: 1, created_at: T + 200, created_by: U1 },
    { version: 4, name: "staging", state: 0, created_at: T + 300, created_by: null },
  ]);
  assert.deepEqual(
    query(engine, "SELECT version, targets IS NOT NULL AS registered, created_at FROM manifest_versions"),
    [
      { version: 1, registered: 1, created_at: T + 79 },
      { version: 2, registered: 0, created_at: T + 400 },
      { version: 3, registered: 1, created_at: T + 500 },
    ],
  );
  // Being disabled isn't a version. It outlasted the pool's deletion, so the
  // pool that was made again is disabled with it.
  assert.deepEqual(
    query(engine, "SELECT version, definition IS NOT NULL AS defined, created_at FROM pool_versions"),
    [
      { version: 1, defined: 1, created_at: T + 2 },
      { version: 2, defined: 0, created_at: T + 800 },
      { version: 3, defined: 1, created_at: T + 900 },
    ],
  );
  assert.deepEqual(query(engine, "SELECT pool_version, state, created_at, created_by FROM pool_states"), [
    { pool_version: 1, state: 1, created_at: T + 700, created_by: U1 },
    { pool_version: 3, state: 1, created_at: T + 900, created_by: U1 },
  ]);
  assert.deepEqual(query(engine, "SELECT version, state, reason FROM worker_states"), [
    { version: 1, state: 2, reason: null },
  ]);
});

test("a pool ends as 0.12's rotation left it running, whatever older epochs say", () => {
  const dir = mainProject("test-0ca263be9936");
  const active = join(dir, "orchestration.sqlite");
  const T = 1795277794916;
  edit(
    active,
    `INSERT INTO pool_states VALUES ('lambda-pool', 1, 1, ${T + 700}, NULL);
     INSERT INTO pools VALUES (2, 'PTN2', 1, 'lambda-pool', NULL, ${T + 800}, NULL);`,
  );
  // Rotated as 0.12.0 rotated: no states, and no deletions.
  mkdirSync(join(dir, "orchestration"));
  copyFileSync(active, join(dir, "orchestration", "1.sqlite"));
  edit(active, "DELETE FROM pool_states; DELETE FROM pools WHERE pool_definition_id IS NULL;");
  const report = migrateProject(dir, OPTIONS);
  assert.deepEqual(report.failed, []);
  assert.deepEqual(report.pools, ["WF2j/lambda-pool"]);
  const engine = join(dir, "engine.sqlite");
  // Running, and enabled as it's made again.
  assert.deepEqual(
    query(engine, "SELECT version, definition IS NOT NULL AS defined, created_at, created_by FROM pool_versions"),
    [
      { version: 1, defined: 1, created_at: T + 2, created_by: null },
      { version: 2, defined: 0, created_at: T + 800, created_by: null },
      { version: 3, defined: 1, created_at: T + 800, created_by: null },
    ],
  );
  assert.deepEqual(query(engine, "SELECT pool_version, state, created_at FROM pool_states"), [
    { pool_version: 1, state: 1, created_at: T + 700 },
  ]);
});

test("main's shape: the catalog, and an execution suspended on a path", () => {
  const dir = mainProject("test-34b4414a6a20");
  const report = migrateProject(dir, OPTIONS);
  assert.deepEqual(report.failed, []);
  assert.equal(report.catalog, 1);
  const engine = join(dir, "engine.sqlite");
  // Its id is the catalog's clock, so it's kept.
  assert.deepEqual(query(engine, "SELECT id, path, number FROM catalog_versions"), [
    { id: 1, path: "models/m", number: 1 },
  ]);
  // Waiting for what follows version 1, as its workspace sees it.
  const [workspace] = query<{ id: number }>(engine, "SELECT id FROM workspaces");
  const waits = query<{ dependency: string; any_of: number }>(engine, "SELECT dependency, any_of FROM execution_waits");
  assert.deepEqual(waits, [{ dependency: `models/m@1+${workspace!.id}`, any_of: 1 }]);
});

test("main's shape: a spawned workflow shows its run's result", () => {
  const dir = mainProject("test-c591a9d261b0");
  migrateProject(dir, OPTIONS);
  const spawned = executions(dir).filter((e) => e.kind === "spawned");
  assert.equal(spawned.length, 2);
  for (const e of spawned) {
    const result = JSON.parse(e.result!);
    assert.equal(result.type, "spawned");
    assert.equal(result.result.type, "value");
    // The run it spawned, with its target, as the run topic shows it.
    assert.match(result.execution.executionId, /^R\w+:1:1$/);
    assert.equal(typeof result.execution.target, "string");
  }
});

test("main's shape: an execution a worker had gets its session back, disconnected", () => {
  const dir = mainProject("test-a5bd4341bdc9");
  const report = migrateProject(dir, OPTIONS);
  assert.equal(report.assigned, 1);
  const sessions = query<{ id: number; external_id: string; disconnected_at: number; expired_at: number | null }>(
    join(dir, "engine.sqlite"),
    "SELECT id, external_id, disconnected_at, expired_at FROM sessions",
  );
  assert.deepEqual(sessions, [{ id: 1, external_id: "ZJTVJY2sjNjDP", disconnected_at: OPTIONS.now, expired_at: null }]);
  const assigned = query<{ session_id: number; completed_at: number | null }>(
    join(dir, "engine.sqlite"),
    "SELECT session_id, completed_at FROM executions WHERE session_id IS NOT NULL",
  );
  assert.deepEqual(assigned, [{ session_id: 1, completed_at: null }]);
});

test("main's shape: logs, from each epoch", () => {
  const dir = mainProject("test-28abea07dfef");
  const report = migrateProject(dir, OPTIONS);
  assert.equal(report.messages, 2);
  const old = query<{ template: string }>(
    join(dir, "logs.sqlite"),
    "SELECT t.template FROM messages m JOIN templates t ON t.id = m.template_id ORDER BY m.id",
  );
  const migrated = query<{ template: string }>(
    join(dir, "telemetry.sqlite"),
    "SELECT t.template FROM messages m JOIN templates t ON t.id = m.template_id ORDER BY m.id",
  );
  assert.deepEqual(migrated, old);
});

test("a migration that fails leaves nothing behind, and is tried again", () => {
  // Workspaces, and nothing else a project needs.
  const dir = join(mkdtempSync(join(tmpdir(), "coflux-migrate-")), "projects", PROJECT);
  restore(join(dir, "orchestration.sqlite"), "CREATE TABLE workspaces (id INTEGER PRIMARY KEY, external_id TEXT);");
  assert.throws(() => migrateProject(dir, OPTIONS));
  assert.deepEqual(readdirSync(dir).sort(), ["orchestration.sqlite"]);
  assert.equal(needsMigration(dir), true);
});

test("a migration that fails at the end, with telemetry under way, leaves nothing behind", () => {
  const { dir } = elixirProject();
  // A logs database with none of its tables.
  restore(join(dir, "logs.sqlite"), "CREATE TABLE other (id INTEGER);");
  assert.throws(() => migrateProject(dir, OPTIONS));
  assert.deepEqual(readdirSync(dir).sort(), ["logs.sqlite", "orchestration.sqlite"]);
  assert.equal(needsMigration(dir), true);
});
