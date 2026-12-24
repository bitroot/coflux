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
  `
  ALTER TABLE steps ADD COLUMN options TEXT NOT NULL DEFAULT '{}';
  ALTER TABLE executions ADD COLUMN successor INTEGER;

  ALTER TABLE runs ADD COLUMN idempotency_key TEXT;
  CREATE INDEX runs_idempotency_key ON runs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

  -- What an execution is held back for. A row goes when what it names has an
  -- answer, so anything here is still pending. Waits in a select are any-of:
  -- first wins, and the others go with it. Depends on an external id, because
  -- the execution it names may be in another run.
  CREATE TABLE execution_waits (
    run_id INTEGER NOT NULL,
    step INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    dependency TEXT NOT NULL,
    any_of INTEGER NOT NULL,
    PRIMARY KEY (run_id, step, attempt, dependency)
  ) STRICT, WITHOUT ROWID;

  CREATE INDEX execution_waits_dependency ON execution_waits (dependency);

  -- Calls blocked on a result. These last as long as the socket they came in on,
  -- which can be longer than memory: the engine can lose its memory with it open,
  -- and a worker only sends a call again if its connection dropped.
  CREATE TABLE parked_calls (
    session_id INTEGER NOT NULL,
    request_id INTEGER NOT NULL,
    source TEXT NOT NULL,
    handles TEXT NOT NULL,
    expires_at INTEGER,
    suspend INTEGER NOT NULL,
    PRIMARY KEY (session_id, request_id)
  ) STRICT, WITHOUT ROWID;
  `,
  `
  -- When a session with work running was last known to be alive. Silence is what
  -- lets an engine be unloaded, so memory can't be what remembers this. Written when
  -- work starts and when a liveness check passes, not for every message.
  ALTER TABLE sessions ADD COLUMN seen_at INTEGER;
  `,
  `
  -- What a run was started with, and by what: requires and memo, which its steps
  -- inherit, and the execution that spawned it, by external id since it's in
  -- another run. JSON, because they're only read with the run.
  ALTER TABLE runs ADD COLUMN options TEXT NOT NULL DEFAULT '{}';

  -- Memo hits are found through this on every memoised submit. Partial, so that
  -- only memoised steps pay for it.
  ALTER TABLE steps ADD COLUMN memo_key TEXT;
  CREATE INDEX steps_memo ON steps (run_id, memo_key) WHERE memo_key IS NOT NULL;

  -- Steps this attempt is linked to without having created them: memo hits on a
  -- step of another parent. [step, attempt, group].
  ALTER TABLE executions ADD COLUMN links TEXT;
  -- What this attempt persisted: asset id -> summary.
  ALTER TABLE executions ADD COLUMN assets TEXT;

  -- What an attempt has read: the run topic's dependencies. Rows rather than JSON
  -- on the attempt, because a parent reading each of thousands of children would
  -- rewrite an ever larger row every time, and eventually outgrow it. The detail
  -- is what the topic shows, so it survives what it names being archived.
  CREATE TABLE execution_dependencies (
    run_id INTEGER NOT NULL,
    step INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    dependency TEXT NOT NULL,
    detail TEXT NOT NULL,
    PRIMARY KEY (run_id, step, attempt, dependency)
  ) STRICT, WITHOUT ROWID;

  -- Written when a cacheable step succeeds. Self-contained, so that a hit is one
  -- primary key lookup and never needs the run that produced it, which may be in
  -- cold storage. The result carries everything it refers to, assets included.
  CREATE TABLE cache_entries (
    cache_key TEXT NOT NULL,
    workspace_id INTEGER NOT NULL,
    execution TEXT NOT NULL,
    module TEXT NOT NULL,
    target TEXT NOT NULL,
    result TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (cache_key, workspace_id)
  ) STRICT, WITHOUT ROWID;

  -- One row per asset, whatever it holds: a row per file was most of the database
  -- in practice. The id is derived from the contents, which is what dedupes them,
  -- with no hash column or index to pay for.
  CREATE TABLE assets (
    external_id TEXT PRIMARY KEY,
    name TEXT,
    entries TEXT NOT NULL,
    total_count INTEGER NOT NULL,
    total_size INTEGER NOT NULL,
    created_at INTEGER NOT NULL
  ) STRICT, WITHOUT ROWID;
  `,
  `
  -- Questions a run asks a person. They're the run's history, so they're keyed
  -- by it. What was asked is JSON, as it's only ever read whole. Submitters are
  -- the run's attempts that asked it ([step, attempt]), and dependents the
  -- executions, from any run, that have waited on it: an answer changes what
  -- each of them shows. Written rarely, at human pace, so JSON is cheaper than
  -- rows for both.
  CREATE TABLE inputs (
    run_id INTEGER NOT NULL,
    number INTEGER NOT NULL,
    workspace_id INTEGER NOT NULL,
    key TEXT,
    details TEXT NOT NULL,
    submitters TEXT NOT NULL,
    dependents TEXT NOT NULL DEFAULT '[]',
    response TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, number)
  ) STRICT, WITHOUT ROWID;

  -- The checkpoint an attempt holds: every name it carries forward, with null
  -- for one it reset. Null for an attempt that never wrote, which then holds
  -- whatever it was handed. One column rather than a row per name, because
  -- they're written often and always read whole.
  ALTER TABLE executions ADD COLUMN checkpoints TEXT;
  `,
  `
  -- The groups an attempt opened for its children: id -> [name, concurrency].
  -- JSON on the attempt, like its links, as they're written rarely and read with it.
  ALTER TABLE executions ADD COLUMN groups TEXT;
  `,
  `
  -- A step's streams, by their index within it. Registrations are the attempts
  -- that produced into it, in order, as [attempt, buffer, timeout_ms, head when
  -- it registered]: the last one's config is in force. JSON, as there are only
  -- more after a suspend. The closure says why, with the error if it errored.
  CREATE TABLE streams (
    run_id INTEGER NOT NULL,
    step INTEGER NOT NULL,
    idx INTEGER NOT NULL,
    workspace_id INTEGER NOT NULL,
    position INTEGER NOT NULL,
    registrations TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    closed_at INTEGER,
    closed_by INTEGER,
    reason TEXT,
    error TEXT,
    PRIMARY KEY (run_id, step, idx)
  ) STRICT, WITHOUT ROWID;

  CREATE TABLE stream_items (
    run_id INTEGER NOT NULL,
    step INTEGER NOT NULL,
    idx INTEGER NOT NULL,
    sequence INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    value TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, step, idx, sequence)
  ) STRICT, WITHOUT ROWID;

  -- Open subscriptions, by consumer attempt and the id it gave. Gone when it
  -- ends, so a wake reads only what's live. Where delivery had got to is
  -- written when it starts and then only occasionally: see streams.ts. The
  -- stream is by external id, as it may be another run's.
  CREATE TABLE stream_subscriptions (
    run_id INTEGER NOT NULL,
    step INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    subscription INTEGER NOT NULL,
    stream TEXT NOT NULL,
    stride TEXT,
    prefetch INTEGER NOT NULL,
    cursor INTEGER NOT NULL,
    delivered INTEGER NOT NULL,
    acked INTEGER NOT NULL,
    acked_seq INTEGER NOT NULL,
    PRIMARY KEY (run_id, step, attempt, subscription)
  ) STRICT, WITHOUT ROWID;
  `,
  `
  -- The catalog: one row per publish at a path. It isn't run history, so it
  -- stays hot however old it is, and each value is stored whole on its row, as
  -- the run that published it may be in cold storage. The id is the catalog's
  -- clock: rows are never deleted, so it only goes up. The number is the
  -- per-path ordinal people use (path@6), allocated once across workspaces, so
  -- within a path number order and id order agree. Published by an execution's
  -- external id, or null for one published through the API.
  CREATE TABLE catalog_versions (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL,
    number INTEGER NOT NULL,
    workspace_id INTEGER NOT NULL,
    value TEXT NOT NULL,
    published_by TEXT,
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE UNIQUE INDEX catalog_versions_path ON catalog_versions (path, number);

  -- The catalog an execution reads, as a catalog_versions id: a snapshot chosen
  -- for it when it's created, or else the one fixed when it's assigned.
  ALTER TABLE executions ADD COLUMN catalog_sequence INTEGER;
  -- The versions this attempt published, by id. JSON, as they're few and
  -- only read with the attempt.
  ALTER TABLE executions ADD COLUMN published TEXT;
  `,
  `
  -- Service tokens. Found by the hash of their random part, on every request
  -- that carries one. Who made one is a principal as JSON, {type, externalId},
  -- as it is wherever something records who did it. Times are in seconds, as
  -- the topics have always shown them.
  CREATE TABLE tokens (
    id INTEGER PRIMARY KEY,
    external_id TEXT NOT NULL UNIQUE,
    token_hash TEXT NOT NULL UNIQUE,
    name TEXT,
    workspaces TEXT,
    created_by TEXT,
    created_at INTEGER NOT NULL,
    expires_at INTEGER,
    revoked_at INTEGER
  ) STRICT;

  -- One current value per name and scope, encrypted. Nothing older is kept.
  CREATE TABLE secrets (
    name TEXT NOT NULL,
    scope TEXT NOT NULL,
    version INTEGER NOT NULL,
    nonce BLOB NOT NULL,
    ciphertext BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    updated_by TEXT,
    PRIMARY KEY (name, scope)
  ) STRICT, WITHOUT ROWID;

  -- Studio's public keys, kid -> Ed25519 key, as last fetched. One row.
  CREATE TABLE studio_keys (
    id INTEGER PRIMARY KEY CHECK (id = 0),
    keys TEXT NOT NULL,
    fetched_at INTEGER NOT NULL
  ) STRICT;

  -- Pool definitions, as the API gives them back.
  CREATE TABLE pools (
    workspace_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    definition TEXT NOT NULL,
    disabled INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    updated_by TEXT,
    PRIMARY KEY (workspace_id, name)
  ) STRICT, WITHOUT ROWID;

  -- Who started a run is in its options. Its workspace and root target are
  -- columns, so that a workflow's recent runs are found without a scan.
  ALTER TABLE runs ADD COLUMN workspace_id INTEGER;
  ALTER TABLE runs ADD COLUMN module TEXT;
  ALTER TABLE runs ADD COLUMN target TEXT;
  CREATE INDEX runs_target ON runs (workspace_id, module, target, created_at);

  -- Who asked for an attempt, where someone did: a re-run.
  ALTER TABLE executions ADD COLUMN created_by TEXT;
  -- Who published a version through the API.
  ALTER TABLE catalog_versions ADD COLUMN created_by TEXT;
  -- How many executions a session has been given, and which of them an
  -- execution was. The count is only written when an execution ends that
  -- nothing still running could tell it from: see lifecycle.ts.
  ALTER TABLE sessions ADD COLUMN executions INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE executions ADD COLUMN ordinal INTEGER;
  `,
  `
  -- Cold storage. While a run's bundle is being put, archiving holds its
  -- digest. Once the put is confirmed the run's history goes, and archived
  -- holds the digest a fetched bundle has to match, and how the run ended, for
  -- the workflow topic. The row itself stays as the run's summary, so that its
  -- id, workspace, target, idempotency key and options are all still here.
  ALTER TABLE runs ADD COLUMN archiving TEXT;
  ALTER TABLE runs ADD COLUMN archived TEXT;

  -- How far the archiver's walk through runs, oldest first, has got, so that a
  -- wake doesn't start it again from the beginning, over everything it's
  -- archived. One row.
  CREATE TABLE cold_storage (
    id INTEGER PRIMARY KEY CHECK (id = 0),
    cursor INTEGER NOT NULL
  ) STRICT;
  `,
  `
  -- A forced pass, as rotate_epoch starts: how far it's got, and the newest run
  -- there was when it started, which is where it stops. Null when there's none.
  ALTER TABLE cold_storage ADD COLUMN forced_cursor INTEGER;
  ALTER TABLE cold_storage ADD COLUMN forced_until INTEGER;
  `,
  `
  -- Workers launched for pools: one row through each one's whole life, with
  -- the launcher's data for finding it again once its launch has landed. The
  -- external id isn't indexed: only a live worker is looked up by it, and the
  -- live ones are all in memory. What's only for deciding when to poll, or
  -- whether a stop is due again, is in memory, and safe to lose.
  CREATE TABLE workers (
    id INTEGER PRIMARY KEY,
    external_id TEXT NOT NULL,
    workspace_id INTEGER NOT NULL,
    pool TEXT NOT NULL,
    session_id INTEGER,
    state INTEGER NOT NULL DEFAULT 0, -- 0: active, 2: draining
    data TEXT,
    expires_at INTEGER,
    started_at INTEGER,
    start_error TEXT,
    stopping_at INTEGER,
    signalled_at INTEGER,
    stop_requested_at INTEGER,
    stop_error TEXT,
    deactivated_at INTEGER,
    error TEXT,
    logs TEXT,
    created_at INTEGER NOT NULL
  ) STRICT;

  CREATE INDEX workers_active ON workers (id) WHERE deactivated_at IS NULL;
  -- The pool topic shows a pool's latest workers.
  CREATE INDEX workers_pool ON workers (workspace_id, pool, id);

  -- When a pool worker last went idle, which its idle timeout runs from. Only
  -- written for a pool's workers, and only when they have a timeout to wait
  -- out: the engine can be unloaded in the meantime.
  ALTER TABLE sessions ADD COLUMN idle_at INTEGER;

  -- How a pool's launches are going, as JSON: failures to back off from, a
  -- throttle to wait out, and how long its workers are known to live for.
  -- Written when one of those changes, which is rarely.
  ALTER TABLE pools ADD COLUMN launches TEXT;
  `,
  `
  -- When a session said it's draining, after which it's given nothing more:
  -- it says so once, and has to be held to it after losing memory.
  ALTER TABLE sessions ADD COLUMN draining_at INTEGER;

  -- The launcher a worker was launched with, as the pool defined it then, with
  -- its secrets still by name. It's polled and stopped through that, whatever
  -- has become of the pool since.
  ALTER TABLE workers ADD COLUMN launcher TEXT;
  `,
  `
  -- Why an attempt was made, as its position in CAUSES (see usage.ts): a
  -- step's first, a retry, and so on. Usage counts attempts by it.
  ALTER TABLE executions ADD COLUMN cause INTEGER NOT NULL DEFAULT 0;

  -- Attempts by when they were assigned, so that those of a period are counted
  -- without reading the rest. It has what they're counted by, and the
  -- workspace each ran in, so the count is read from here alone, for the
  -- project or for one workspace. Costs a write per attempt assigned.
  CREATE INDEX executions_assigned ON executions (assigned_at, workspace_id, cause)
    WHERE assigned_at IS NOT NULL;
  `,
  `
  -- The metrics an attempt defined, as JSON by key: how each is to be charted.
  -- Its points are telemetry, kept apart.
  ALTER TABLE executions ADD COLUMN metrics TEXT;
  `,
  `
  -- Configuration is kept as its history: a row per thing, written once, and a
  -- version per change to it, appended, holding the whole of it after the
  -- change, and who made it (null for the engine acting on its own). What a
  -- thing is now is its latest version, found on the primary key, so reads
  -- scale with things and not with history. A removal is a version with
  -- nothing in it. Nothing here is updated or deleted, except where it says.
  -- What there was before this becomes version 1, as of when the thing was
  -- made.

  CREATE TABLE workspace_versions (
    workspace_id INTEGER NOT NULL REFERENCES workspaces,
    version INTEGER NOT NULL,
    name TEXT NOT NULL,
    base_id INTEGER REFERENCES workspaces,
    state INTEGER NOT NULL, -- 0: active, 1: paused, 2: archived
    created_at INTEGER NOT NULL,
    created_by TEXT,
    PRIMARY KEY (workspace_id, version)
  ) STRICT, WITHOUT ROWID;

  -- Archiving renamed a workspace, to free its name. Names are now unique
  -- among live workspaces, which is checked when one is named, so an archived
  -- one keeps its own.
  INSERT INTO workspace_versions (workspace_id, version, name, base_id, state, created_at)
  SELECT id, 1,
    CASE WHEN state = 2 AND instr(name, '#') > 0 THEN substr(name, 1, instr(name, '#') - 1)
      ELSE name END,
    base_id, state, created_at
  FROM workspaces;

  -- The table can't be rebuilt without these while others refer to it, and
  -- they can't be dropped, as one is unique and the other a foreign key. So
  -- they're left holding nothing of use: the name is '#' and the external id,
  -- which no workspace's name can be, as a name can't have '#' in it.
  UPDATE workspaces SET name = '#' || external_id, base_id = NULL;
  ALTER TABLE workspaces DROP COLUMN state;

  ALTER TABLE manifests RENAME TO manifests_old;

  CREATE TABLE manifests (
    workspace_id INTEGER NOT NULL REFERENCES workspaces,
    module TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, module)
  ) STRICT, WITHOUT ROWID;

  -- A registration that changes nothing isn't a version.
  CREATE TABLE manifest_versions (
    workspace_id INTEGER NOT NULL,
    module TEXT NOT NULL,
    version INTEGER NOT NULL,
    targets TEXT, -- null: the module was removed
    created_at INTEGER NOT NULL,
    created_by TEXT,
    PRIMARY KEY (workspace_id, module, version),
    FOREIGN KEY (workspace_id, module) REFERENCES manifests
  ) STRICT, WITHOUT ROWID;

  INSERT INTO manifests SELECT workspace_id, module, created_at FROM manifests_old;
  INSERT INTO manifest_versions (workspace_id, module, version, targets, created_at)
  SELECT workspace_id, module, 1, targets, created_at FROM manifests_old;
  DROP TABLE manifests_old;

  ALTER TABLE pools RENAME TO pools_old;

  -- How a pool's launches are going isn't configuration, so it's still
  -- overwritten here, and cleared when the pool is deleted.
  CREATE TABLE pools (
    workspace_id INTEGER NOT NULL REFERENCES workspaces,
    name TEXT NOT NULL,
    launches TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, name)
  ) STRICT, WITHOUT ROWID;

  CREATE TABLE pool_versions (
    workspace_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    definition TEXT, -- null: the pool was deleted
    disabled INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    created_by TEXT,
    PRIMARY KEY (workspace_id, name, version),
    FOREIGN KEY (workspace_id, name) REFERENCES pools
  ) STRICT, WITHOUT ROWID;

  INSERT INTO pools SELECT workspace_id, name, launches, updated_at FROM pools_old;
  INSERT INTO pool_versions
  SELECT workspace_id, name, 1, definition, disabled, updated_at, updated_by FROM pools_old;
  DROP TABLE pools_old;

  -- A worker is active until it has a row here. The reason is why: someone
  -- asked (requested), or the engine drained it as it was idle, about to be
  -- ended (expiring) or had run all it may (spent). Null for one from before
  -- this was kept. How a worker was stopped stays on it, as each part of
  -- that fills once, but for the stop error, which is the latest attempt's.
  CREATE TABLE worker_states (
    worker_id INTEGER NOT NULL REFERENCES workers,
    version INTEGER NOT NULL,
    state INTEGER NOT NULL, -- 0: active, 2: draining
    reason TEXT,
    created_at INTEGER NOT NULL,
    created_by TEXT,
    PRIMARY KEY (worker_id, version)
  ) STRICT, WITHOUT ROWID;

  INSERT INTO worker_states (worker_id, version, state, created_at)
  SELECT id, 1, state, created_at FROM workers WHERE state != 0;
  ALTER TABLE workers DROP COLUMN state;

  ALTER TABLE secrets RENAME TO secrets_old;

  CREATE TABLE secrets (
    name TEXT NOT NULL,
    scope TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (name, scope)
  ) STRICT, WITHOUT ROWID;

  -- Who set each version, and when, in seconds as before. Only the latest
  -- version keeps its value: setting a secret clears the one it replaces, and
  -- deleting it clears its last, so that nothing it held can be read back.
  -- That's the one change made to a version. A latest version with no value
  -- is a deleted secret.
  CREATE TABLE secret_versions (
    name TEXT NOT NULL,
    scope TEXT NOT NULL,
    version INTEGER NOT NULL,
    nonce BLOB,
    ciphertext BLOB,
    created_at INTEGER NOT NULL,
    created_by TEXT,
    PRIMARY KEY (name, scope, version),
    FOREIGN KEY (name, scope) REFERENCES secrets
  ) STRICT, WITHOUT ROWID;

  INSERT INTO secrets SELECT name, scope, created_at FROM secrets_old;
  INSERT INTO secret_versions
  SELECT name, scope, version, nonce, ciphertext, updated_at, updated_by FROM secrets_old;
  DROP TABLE secrets_old;

  -- The versions that hold a value, which are each secret's current one, with
  -- the value, so that looking one up for a launch or a poll reads a row per
  -- scope. A version's entry goes when its value is cleared.
  CREATE INDEX secret_versions_current ON secret_versions (name, scope, version, nonce, ciphertext)
    WHERE ciphertext IS NOT NULL;
  `,
  `
  -- Who asked for a session, as a principal: a worker someone started says
  -- who, or which token. Null for one the engine opened itself, for a pool's
  -- worker. Written with the session, so it costs nothing more.
  ALTER TABLE sessions ADD COLUMN created_by TEXT;
  `,
  `
  -- A workspace's most recent runs, whatever they're of, found without a scan
  -- (runs_target being by target before it's by when).
  CREATE INDEX runs_workspace ON runs (workspace_id, created_at);
  `,
  `
  -- A workspace's most recent inputs, besides those being waited on: the
  -- answered ones by when they were answered, which is in the response, and
  -- the unanswered ones by when they were asked.
  CREATE INDEX inputs_answered ON inputs (workspace_id, json_extract(response, '$.createdAt'))
    WHERE response IS NOT NULL;
  CREATE INDEX inputs_unanswered ON inputs (workspace_id, created_at)
    WHERE response IS NULL;
  `,
  `
  -- What a worker's launcher last said it's waiting on (a pod that can't be
  -- scheduled), from a poll. Written when it changes, and kept once the
  -- worker's gone, for why one that never connected didn't.
  ALTER TABLE workers ADD COLUMN detail TEXT;
  `,
  `
  -- The worker a session was for, which is how an execution's pool is found
  -- from the session it ran in, long after either is live.
  CREATE INDEX workers_session ON workers (session_id);
  `,
  `
  -- What sessions have said they can run, each list kept once. Every worker
  -- started from the same code says the same, and a list can be thousands of
  -- bytes where the rest of a session is a few hundred, which matters as
  -- sessions are kept. A list is its targets' keys in order, as JSON, and is
  -- found by that, which only happens when a session says what it can run.
  -- One that hasn't yet has none.
  CREATE TABLE target_sets (
    id INTEGER PRIMARY KEY,
    targets TEXT NOT NULL UNIQUE
  ) STRICT;

  INSERT INTO target_sets (targets)
  SELECT DISTINCT targets FROM sessions WHERE targets IS NOT NULL;

  ALTER TABLE sessions ADD COLUMN target_set_id INTEGER REFERENCES target_sets;
  UPDATE sessions
  SET target_set_id = (SELECT t.id FROM target_sets t WHERE t.targets = sessions.targets)
  WHERE targets IS NOT NULL;
  ALTER TABLE sessions DROP COLUMN targets;
  `,
  `
  -- The version of its pool that a worker was launched from, in place of a
  -- copy of the launcher that version has: a worker is polled and stopped
  -- through its version's, whatever has become of the pool since, and a pool's
  -- versions are kept. Null for one that isn't known to be from any. A worker
  -- from before this was kept is from the version there was when it was made.
  ALTER TABLE workers ADD COLUMN pool_version INTEGER;
  UPDATE workers SET pool_version = (
    SELECT MAX(v.version) FROM pool_versions v
    WHERE v.workspace_id = workers.workspace_id AND v.name = workers.pool
      AND v.definition IS NOT NULL AND v.created_at <= workers.created_at
  );
  ALTER TABLE workers DROP COLUMN launcher;
  `,
  `
  -- A session that's over is kept, for what ran in it, but nothing can connect
  -- to it again, so the hash of its secret goes as it ends. This is for those
  -- that ended before it did.
  UPDATE sessions SET secret_hash = '' WHERE expired_at IS NOT NULL AND secret_hash <> '';
  `,
  `
  -- The version a pool was restored to, for a version that was made by going
  -- back to an earlier one, so that its history says so.
  ALTER TABLE pool_versions ADD COLUMN restored INTEGER;
  `,
  `
  -- Whether a pool is disabled isn't part of its definition, so being enabled
  -- or disabled isn't a version of it. Each time it was is here, with the
  -- version it was at, and the latest since it was last deleted says whether
  -- it is: one that's made again, created or restored, starts enabled.
  CREATE TABLE pool_states (
    id INTEGER PRIMARY KEY,
    workspace_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    pool_version INTEGER NOT NULL,
    state INTEGER NOT NULL, -- 0: active, 1: disabled
    created_at INTEGER NOT NULL,
    created_by TEXT,
    FOREIGN KEY (workspace_id, name) REFERENCES pools
  ) STRICT;

  -- (By version, and then id, which is the order they were in.)
  CREATE INDEX pool_states_version ON pool_states (workspace_id, name, pool_version);

  -- The versions that were only being enabled or disabled: the pool as the
  -- one before had it.
  -- (Not temporary tables, as Cloud can't make them.)
  CREATE TABLE switches AS
  SELECT v.workspace_id, v.name, v.version, v.disabled, v.created_at, v.created_by
  FROM pool_versions v
  WHERE v.definition IS NOT NULL AND v.restored IS NULL
    AND v.definition = (
      SELECT p.definition FROM pool_versions p
      WHERE p.workspace_id = v.workspace_id AND p.name = v.name AND p.version < v.version
      ORDER BY p.version DESC LIMIT 1
    );

  -- What's left of each, by the version that it's now part of: the latest
  -- before it that's staying.
  CREATE TABLE switched AS
  SELECT s.workspace_id, s.name, s.version, (
    SELECT MAX(p.version) FROM pool_versions p
    WHERE p.workspace_id = s.workspace_id AND p.name = s.name AND p.version < s.version
      AND NOT EXISTS (
        SELECT 1 FROM switches o
        WHERE o.workspace_id = p.workspace_id AND o.name = p.name AND o.version = p.version
      )
  ) AS base
  FROM switches s;

  -- Those, and any other version that left the pool other than as it would
  -- now be left: as the one before had it, or enabled where it's the first,
  -- or follows a deletion. (One from before configuration was kept as history
  -- can be disabled from the first.)
  INSERT INTO pool_states (workspace_id, name, pool_version, state, created_at, created_by)
  SELECT workspace_id, name, pool_version, disabled, created_at, created_by FROM (
    SELECT s.workspace_id, s.name, t.base AS pool_version, s.disabled, s.created_at,
      s.created_by, s.version AS position
    FROM switches s
    JOIN switched t ON t.workspace_id = s.workspace_id AND t.name = s.name AND t.version = s.version
    UNION ALL
    SELECT v.workspace_id, v.name, v.version, v.disabled, v.created_at, v.created_by, v.version
    FROM pool_versions v
    WHERE v.definition IS NOT NULL
      AND NOT EXISTS (
        SELECT 1 FROM switches s
        WHERE s.workspace_id = v.workspace_id AND s.name = v.name AND s.version = v.version
      )
      AND v.disabled != COALESCE((
        SELECT CASE WHEN p.definition IS NULL THEN 0 ELSE p.disabled END FROM pool_versions p
        WHERE p.workspace_id = v.workspace_id AND p.name = v.name AND p.version < v.version
        ORDER BY p.version DESC LIMIT 1
      ), 0)
  )
  ORDER BY workspace_id, name, position;

  -- (Versions keep their numbers, which workers and restores refer to.)
  UPDATE workers SET pool_version = (
    SELECT t.base FROM switched t
    WHERE t.workspace_id = workers.workspace_id AND t.name = workers.pool
      AND t.version = workers.pool_version
  )
  WHERE EXISTS (
    SELECT 1 FROM switched t
    WHERE t.workspace_id = workers.workspace_id AND t.name = workers.pool
      AND t.version = workers.pool_version
  );

  UPDATE pool_versions SET restored = (
    SELECT t.base FROM switched t
    WHERE t.workspace_id = pool_versions.workspace_id AND t.name = pool_versions.name
      AND t.version = pool_versions.restored
  )
  WHERE EXISTS (
    SELECT 1 FROM switched t
    WHERE t.workspace_id = pool_versions.workspace_id AND t.name = pool_versions.name
      AND t.version = pool_versions.restored
  );

  DELETE FROM pool_versions
  WHERE EXISTS (
    SELECT 1 FROM switches s
    WHERE s.workspace_id = pool_versions.workspace_id AND s.name = pool_versions.name
      AND s.version = pool_versions.version
  );

  ALTER TABLE pool_versions DROP COLUMN disabled;
  DROP TABLE switches;
  DROP TABLE switched;

  -- A pool's latest deletion, without going through the rest of its versions.
  -- (With the definition, which is always null here, so that it's all that's
  -- read: without it, the versions themselves seem as good.)
  CREATE INDEX pool_versions_deleted ON pool_versions (workspace_id, name, version, definition)
    WHERE definition IS NULL;
  `,
  `
  -- Whether a call cancels the executions it was waiting on, besides what
  -- answered it.
  ALTER TABLE parked_calls ADD COLUMN cancel_remaining INTEGER NOT NULL DEFAULT 0;
  `,
  `
  -- What a worker called the request that made this, so that when it's sent
  -- again, the reply having been lost with the connection, it isn't made again.
  -- Unique among the requests of the attempt that asked, and null for a run's
  -- first step or a version published through the API.
  ALTER TABLE steps ADD COLUMN request_key INTEGER;
  ALTER TABLE catalog_versions ADD COLUMN request_key INTEGER;

  -- A key is looked for on every submit, so it's in the index of a step's
  -- children, rather than all of them being gone through or there being another
  -- index to write to.
  DROP INDEX steps_parent;
  CREATE INDEX steps_parent ON steps (run_id, parent_step, parent_attempt, request_key)
    WHERE parent_step IS NOT NULL;
  CREATE INDEX catalog_versions_request ON catalog_versions (published_by, request_key)
    WHERE request_key IS NOT NULL;
  `,
];
