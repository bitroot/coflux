// The data plane's own database, separate from the engine's: logs and metrics
// are written far more often than anything else, and nothing in the engine
// reads them. Rows are append-only, apart from retention deleting the oldest,
// which walks the rowid, so nothing indexes `created_at`.
//
// Migrations are frozen once released: add to the end, never edit one.

export const migrations: readonly string[] = [
  `
  -- Log templates are repeated far more than they vary, so each is stored once.
  -- \`used_at\` is refreshed at most daily, which is enough for retention to
  -- know a template no longer has any messages.
  CREATE TABLE templates (
    id INTEGER PRIMARY KEY,
    hash TEXT NOT NULL UNIQUE,
    template TEXT NOT NULL,
    used_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX templates_used_at ON templates (used_at);

  -- Ids are external ids, as the engine gives them out: nothing here joins
  -- with the engine's database.
  CREATE TABLE messages (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    level INTEGER NOT NULL,
    template_id INTEGER,
    values_json TEXT,
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX messages_run ON messages (run_id, timestamp);
  CREATE INDEX messages_execution ON messages (execution_id, timestamp);

  CREATE TABLE metrics (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value REAL NOT NULL,
    at REAL NOT NULL,
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX metrics_run ON metrics (run_id, at);
  CREATE INDEX metrics_execution ON metrics (execution_id, at);
  `,
];
