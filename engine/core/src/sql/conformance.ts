// What the engine relies on from `Sql`, as plain cases so that each host can run
// them under its own test setup. Passing on Node has to imply passing on any
// host, so the strictest host's limits are in here too.

import type { Sql } from "../host.ts";

export interface Case {
  name: string;
  run(sql: Sql): void;
}

function equal(actual: unknown, expected: unknown): void {
  const a = JSON.stringify(actual);
  const e = JSON.stringify(expected);
  if (a !== e) throw new Error(`expected ${e}, got ${a}`);
}

function throws(fn: () => void, pattern: RegExp): void {
  try {
    fn();
  } catch (error) {
    const message = (error as Error).message;
    if (!pattern.test(message)) {
      throw new Error(`wrong error: ${message}`);
    }
    return;
  }
  throw new Error("expected an error");
}

export const cases: Case[] = [
  {
    name: "round-trips each value type",
    run(sql) {
      sql.run("CREATE TABLE t (i INTEGER, r REAL, s TEXT, b BLOB, n TEXT)");
      sql.run(
        "INSERT INTO t VALUES (?, ?, ?, ?, ?)",
        9007199254740991,
        1.5,
        "é",
        new Uint8Array([0, 255]),
        null,
      );
      const row = sql.get<{ i: number; r: number; s: string; b: Uint8Array; n: null }>(
        "SELECT * FROM t",
      )!;
      equal(row.i, 9007199254740991);
      equal(row.r, 1.5);
      equal(row.s, "é");
      equal(row.b instanceof Uint8Array, true);
      equal([...row.b], [0, 255]);
      equal(row.n, null);
    },
  },
  {
    name: "get returns undefined for no row",
    run(sql) {
      sql.run("CREATE TABLE t (a INTEGER)");
      equal(sql.get("SELECT * FROM t"), undefined);
    },
  },
  {
    name: "all preserves order and RETURNING works",
    run(sql) {
      sql.run("CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT) STRICT");
      const inserted = sql.get<{ a: number }>(
        "INSERT INTO t (b) VALUES ('x') RETURNING a",
      );
      equal(inserted, { a: 1 });
      sql.run("INSERT INTO t (b) VALUES ('y')");
      equal(sql.all("SELECT b FROM t ORDER BY a DESC"), [{ b: "y" }, { b: "x" }]);
    },
  },
  {
    name: "script runs several statements",
    run(sql) {
      sql.script(`
        CREATE TABLE a (x INTEGER);
        -- a comment; with a semicolon
        CREATE TABLE b (y INTEGER);
        INSERT INTO a VALUES (1);
      `);
      equal(sql.all("SELECT x FROM a"), [{ x: 1 }]);
      equal(sql.all("SELECT y FROM b"), []);
    },
  },
  {
    name: "transaction commits and returns",
    run(sql) {
      sql.run("CREATE TABLE t (a INTEGER)");
      const result = sql.transaction(() => {
        sql.run("INSERT INTO t VALUES (1)");
        return "done";
      });
      equal(result, "done");
      equal(sql.all("SELECT a FROM t"), [{ a: 1 }]);
    },
  },
  {
    name: "transaction rolls back and rethrows",
    run(sql) {
      sql.run("CREATE TABLE t (a INTEGER)");
      throws(
        () =>
          sql.transaction(() => {
            sql.run("INSERT INTO t VALUES (1)");
            throw new Error("boom");
          }),
        /boom/,
      );
      equal(sql.all("SELECT a FROM t"), []);
    },
  },
  {
    name: "a nested rollback keeps the outer transaction",
    run(sql) {
      sql.run("CREATE TABLE t (a INTEGER)");
      sql.transaction(() => {
        sql.run("INSERT INTO t VALUES (1)");
        try {
          sql.transaction(() => {
            sql.run("INSERT INTO t VALUES (2)");
            throw new Error("inner");
          });
        } catch {}
        sql.run("INSERT INTO t VALUES (3)");
      });
      equal(sql.all("SELECT a FROM t ORDER BY a"), [{ a: 1 }, { a: 3 }]);
    },
  },
  {
    name: "foreign keys are enforced, and can be deferred",
    run(sql) {
      sql.run("CREATE TABLE p (id INTEGER PRIMARY KEY)");
      sql.run("CREATE TABLE c (p INTEGER NOT NULL REFERENCES p)");
      throws(() => sql.run("INSERT INTO c VALUES (1)"), /FOREIGN KEY/);
      sql.transaction(() => {
        sql.run("PRAGMA defer_foreign_keys = ON");
        sql.run("INSERT INTO c VALUES (1)");
        sql.run("INSERT INTO p VALUES (1)");
      });
      equal(sql.all("SELECT p FROM c"), [{ p: 1 }]);
    },
  },
  {
    name: "the schema features we depend on exist",
    run(sql) {
      sql.script(`
        CREATE TABLE e (
          run_id INTEGER NOT NULL,
          step INTEGER NOT NULL,
          state TEXT,
          PRIMARY KEY (run_id, step)
        ) STRICT, WITHOUT ROWID;
        CREATE INDEX e_active ON e (run_id) WHERE state IS NULL;
      `);
      sql.run(
        "INSERT INTO e VALUES (1, 1, NULL) ON CONFLICT (run_id, step) DO UPDATE SET state = excluded.state",
      );
      equal(sql.get("SELECT json_extract('{\"a\":2}', '$.a') AS v"), { v: 2 });
    },
  },
  {
    name: "a migration can rename a table and drop a column, with foreign keys on",
    run(sql) {
      sql.transaction(() => {
        sql.script(`
          CREATE TABLE p (id INTEGER PRIMARY KEY, a INTEGER, b TEXT) STRICT;
          CREATE TABLE c (p INTEGER NOT NULL REFERENCES p) STRICT;
          CREATE TABLE d (p INTEGER NOT NULL REFERENCES p, x INTEGER) STRICT;
          INSERT INTO p VALUES (1, 2, 'b');
          INSERT INTO c VALUES (1);
          INSERT INTO d VALUES (1, 3);
          ALTER TABLE p DROP COLUMN a;
          ALTER TABLE d RENAME TO d_old;
          CREATE TABLE d (p INTEGER NOT NULL REFERENCES p, x INTEGER, PRIMARY KEY (p, x))
            STRICT, WITHOUT ROWID;
          CREATE TABLE e (
            p INTEGER NOT NULL,
            x INTEGER NOT NULL,
            v BLOB,
            PRIMARY KEY (p, x),
            FOREIGN KEY (p, x) REFERENCES d
          ) STRICT, WITHOUT ROWID;
          INSERT INTO d SELECT p, x FROM d_old;
          INSERT INTO e SELECT p, x, x'00' FROM d_old;
          DROP TABLE d_old;
        `);
      });
      equal(sql.all("SELECT * FROM p"), [{ id: 1, b: "b" }]);
      equal(sql.all("SELECT * FROM d"), [{ p: 1, x: 3 }]);
      throws(() => sql.run("INSERT INTO e VALUES (1, 4, NULL)"), /FOREIGN KEY/);
    },
  },
  {
    name: "a partial index can hold a blob",
    run(sql) {
      sql.script(`
        CREATE TABLE v (k TEXT NOT NULL, n INTEGER NOT NULL, b BLOB, PRIMARY KEY (k, n))
          STRICT, WITHOUT ROWID;
        CREATE INDEX v_set ON v (k, n, b) WHERE b IS NOT NULL;
      `);
      sql.run("INSERT INTO v VALUES ('a', 1, NULL), ('a', 2, x'01')");
      sql.run("UPDATE v SET b = NULL WHERE n = 2");
      sql.run("INSERT INTO v VALUES ('a', 3, x'02')");
      equal(sql.all("SELECT n FROM v WHERE k = ? AND b IS NOT NULL", "a"), [{ n: 3 }]);
    },
  },
  {
    name: "an index on a value within JSON gives rows in its order",
    run(sql) {
      sql.run("CREATE TABLE t (a INTEGER, j TEXT)");
      sql.run("CREATE INDEX t_at ON t (a, json_extract(j, '$.at')) WHERE j IS NOT NULL");
      sql.run(`INSERT INTO t VALUES (1, '{"at":2}'), (1, NULL), (1, '{"at":3}'), (2, '{"at":9}')`);
      const query = `SELECT json_extract(t.j, '$.at') AS at FROM t
        WHERE t.a = ? AND t.j IS NOT NULL ORDER BY json_extract(t.j, '$.at') DESC`;
      equal(sql.all(query, 1), [{ at: 3 }, { at: 2 }]);
      const plan = sql.all<{ detail: string }>(`EXPLAIN QUERY PLAN ${query}`, 1);
      equal(plan.some((step) => step.detail.includes("t_at")), true);
      equal(plan.some((step) => step.detail.includes("TEMP B-TREE")), false);
    },
  },
  {
    name: "refuses more than 100 bound parameters",
    run(sql) {
      const params = new Array<number>(101).fill(1);
      throws(
        () => sql.all(`SELECT ${params.map(() => "?").join(",")}`, ...params),
        /variables/,
      );
    },
  },
  {
    name: "refuses LIKE patterns over 50 bytes",
    run(sql) {
      throws(
        () => sql.all("SELECT 1 WHERE 'a' LIKE ?", "x".repeat(51)),
        /pattern too complex/,
      );
    },
  },
  {
    name: "refuses transaction statements, which would bypass the wrapper",
    run(sql) {
      throws(() => sql.run("BEGIN"), /transaction/i);
      throws(() => sql.run("SAVEPOINT a"), /transaction/i);
    },
  },
  {
    name: "refuses ATTACH",
    run(sql) {
      throws(() => sql.run("ATTACH ':memory:' AS other"), /not authorized/);
    },
  },
];
