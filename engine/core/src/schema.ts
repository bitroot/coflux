// Run-history tables key on (run_id, step, attempt) and are WITHOUT ROWID, so a
// run is relocatable by changing one integer, and a row costs one write rather
// than two. References between runs are external ids, never foreign keys, because
// the other run may be in cold storage.

export const migrations: readonly string[] = [
  `
  CREATE TABLE workspaces (
    id INTEGER PRIMARY KEY,
    external_id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL UNIQUE,
    base_id INTEGER REFERENCES workspaces,
    state INTEGER NOT NULL DEFAULT 0, -- 0: active, 1: paused, 2: archived
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE TABLE manifests (
    workspace_id INTEGER NOT NULL REFERENCES workspaces,
    module TEXT NOT NULL,
    targets TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, module)
  ) STRICT, WITHOUT ROWID;

  -- A session outlives its connection. Everything needed to pick one back up
  -- after an eviction is here, including what it declared it can run.
  CREATE TABLE sessions (
    id INTEGER PRIMARY KEY,
    external_id TEXT NOT NULL UNIQUE,
    secret_hash TEXT NOT NULL,
    workspace_id INTEGER NOT NULL REFERENCES workspaces,
    provides TEXT NOT NULL,
    accepts TEXT NOT NULL,
    targets TEXT,
    concurrency INTEGER NOT NULL DEFAULT 0,
    activation_timeout_ms INTEGER NOT NULL,
    reconnection_timeout_ms INTEGER NOT NULL,
    activated_at INTEGER,
    disconnected_at INTEGER,
    expired_at INTEGER,
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX sessions_live ON sessions (id) WHERE expired_at IS NULL;

  CREATE TABLE runs (
    id INTEGER PRIMARY KEY,
    external_id TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE TABLE steps (
    run_id INTEGER NOT NULL REFERENCES runs,
    number INTEGER NOT NULL,
    parent_step INTEGER,
    parent_attempt INTEGER,
    module TEXT NOT NULL,
    target TEXT NOT NULL,
    type TEXT NOT NULL,
    arguments TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, number)
  ) STRICT, WITHOUT ROWID;

  -- Finding a step's children otherwise scans its run. Partial, so that a run's
  -- first step doesn't pay for it.
  CREATE INDEX steps_parent ON steps (run_id, parent_step, parent_attempt)
    WHERE parent_step IS NOT NULL;

  -- One row through its whole life, rather than a row per stage: each stage
  -- would cost a write either way, and this needs no joins. Result holds what
  -- the run topic publishes for it.
  CREATE TABLE executions (
    run_id INTEGER NOT NULL,
    step INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    workspace_id INTEGER NOT NULL REFERENCES workspaces,
    execute_after INTEGER,
    session_id INTEGER REFERENCES sessions,
    assigned_at INTEGER,
    result TEXT,
    result_at INTEGER,
    completion_kind TEXT,
    completed_at INTEGER,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, step, attempt),
    FOREIGN KEY (run_id, step) REFERENCES steps
  ) STRICT, WITHOUT ROWID;

  -- What a wake has to look at, so that it scales with active work and not with
  -- history. Costs two writes per execution: one in, one out.
  CREATE INDEX executions_active ON executions (created_at) WHERE completed_at IS NULL;
  `,
];
