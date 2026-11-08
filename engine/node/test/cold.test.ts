// Cold storage's choice of what to put, on the engine's state directly, and the
// Node host's archive of what's put.

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdtempSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { forcedPass, startForced } from "../../core/src/cold.ts";
import { migrations } from "../../core/src/schema.ts";
import { migrate } from "../../core/src/sql/migrate.ts";
import { State } from "../../core/src/state.ts";
import { FsColdStore } from "../src/server.ts";
import { NodeSql } from "../src/sql.ts";

function state(): State {
  const sql = new NodeSql(":memory:");
  migrate(sql, migrations);
  return new State(
    {
      sql,
      now: () => 1_000_000_000,
      random: (bytes) => randomBytes(bytes),
      connections: () => [],
      dispatch: () => {},
    },
    { version: "0.0", apiVersion: "0.0", requireAuth: false, superTokenHash: null },
  );
}

function addRun(s: State, external: string, argumentBytes: number): void {
  const { id } = s.sql.get<{ id: number }>(
    "INSERT INTO runs (external_id, created_at) VALUES (?, 0) RETURNING id",
    external,
  )!;
  // Spread across steps, as a big run is: many of them, none huge.
  for (let n = 1; argumentBytes > 0; n++, argumentBytes -= 100_000) {
    s.sql.run(
      `INSERT INTO steps (run_id, number, module, target, type, arguments, created_at)
       VALUES (?, ?, 'm', 't', 'task', ?, 0)`,
      id,
      n,
      "x".repeat(Math.min(argumentBytes, 100_000)),
    );
  }
}

const puts = (s: State) =>
  s.effects.flatMap((effect) => (effect.type === "coldPut" ? [effect.key] : []));

test("a run too big for one bundle stays hot, and isn't read again by later passes", () => {
  const s = state();
  addRun(s, "Small", 1000);
  addRun(s, "Huge", 20 * 1024 * 1024);
  addRun(s, "After", 1000);

  startForced(s);
  for (let i = 0; i < 5 && s.forcedAt !== null; i++) forcedPass(s);
  assert.deepEqual(puts(s).sort(), ["After", "Small"]);

  // Another pass reads nothing of it, so puts nothing and costs nothing.
  s.effects = [];
  s.putting.clear();
  let read = 0;
  const all = s.sql.all.bind(s.sql);
  s.sql.all = (<T>(query: string, ...params: Parameters<typeof all>[1][]) => {
    if (query.includes("FROM steps")) read++;
    return all<T>(query, ...params);
  }) as typeof s.sql.all;
  startForced(s);
  assert.deepEqual(puts(s).sort(), ["After", "Small"]);
  assert.equal(read, 2, "only the two that fit are read");
});

test("archived runs whose ids differ only by case are kept apart", async () => {
  const dir = mkdtempSync(join(tmpdir(), "coflux-cold-"));
  const store = new FsColdStore(dir);
  assert.equal(await store.put("abc", "lower"), true);
  assert.equal(await store.put("ABC", "upper"), true);
  assert.equal(await store.get("abc"), "lower");
  assert.equal(await store.get("ABC"), "upper");
  const names = readdirSync(dir);
  assert.equal(new Set(names.map((name) => name.toLowerCase())).size, 2);
  assert.equal(await store.get("missing"), null);
  assert.equal(await store.put("../escape", "x"), false);
});

test("a put of a key that's put again is superseded, and never lands after the newer one", async () => {
  const dir = mkdtempSync(join(tmpdir(), "coflux-cold-"));
  const store = new FsColdStore(dir);
  const results = await Promise.all([store.put("R", "old"), store.put("R", "new")]);
  // The older one is no longer the engine's to hear about: it would report a
  // put that the newer one has replaced.
  assert.deepEqual(results, [null, true]);
  assert.equal(await store.get("R"), "new");
});
