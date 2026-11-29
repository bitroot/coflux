-- A project's orchestration database as the Elixir server 0.12.0 left it, for
-- migration tests: made by its own migrations and a short session with its CLI
-- and Python adapter. Run R9KP is finished, with flows/square's result cached;
-- RbYr is suspended, its next attempt waiting on input RbYr/i1; R5y6 is queued,
-- with no worker to run it. The token was added after, as 0.12.0 made them,
-- for its random part 0123456789abcdef0123456789abcdef.
CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY) STRICT;
CREATE TABLE tag_sets (id INTEGER PRIMARY KEY, hash BLOB NOT NULL UNIQUE) STRICT;
CREATE TABLE tag_set_items (
  tag_set_id INTEGER NOT NULL,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  FOREIGN KEY (tag_set_id) REFERENCES tag_sets ON DELETE CASCADE
) STRICT;
CREATE TABLE parameter_sets (id INTEGER PRIMARY KEY, hash BLOB NOT NULL UNIQUE) STRICT;
CREATE TABLE parameter_set_items (
  parameter_set_id INTEGER NOT NULL,
  position INTEGER NOT NULL,
  name TEXT NOT NULL,
  default_ TEXT,
  annotation TEXT,
  PRIMARY KEY (parameter_set_id, position),
  FOREIGN KEY (parameter_set_id) REFERENCES parameter_sets ON DELETE CASCADE
) STRICT;
CREATE TABLE manifests (id INTEGER PRIMARY KEY, hash BLOB NOT NULL UNIQUE) STRICT;
CREATE TABLE instructions (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  content TEXT NOT NULL
) STRICT;
CREATE TABLE cache_configs (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  params TEXT NOT NULL,
  max_age INTEGER,
  namespace TEXT,
  version TEXT
) STRICT;
CREATE TABLE workflows (
  id INTEGER PRIMARY KEY,
  manifest_id INTEGER NOT NULL,
  name TEXT NOT NULL,
  parameter_set_id INTEGER NOT NULL,
  instruction_id INTEGER,
  wait_for INTEGER NOT NULL,
  cache_config_id INTEGER,
  defer_params TEXT,
  delay INTEGER NOT NULL,
  retry_limit INTEGER NOT NULL,
  retry_backoff_min INTEGER NOT NULL,
  retry_backoff_max INTEGER NOT NULL,
  recurrent INTEGER NOT NULL DEFAULT 0,
  requires_tag_set_id INTEGER, timeout INTEGER NOT NULL DEFAULT 0, memo INTEGER, streams_buffer INTEGER, streams_timeout_ms INTEGER,
  UNIQUE (manifest_id, name),
  FOREIGN KEY (manifest_id) REFERENCES manifests ON DELETE CASCADE,
  FOREIGN KEY (instruction_id) REFERENCES instructions ON DELETE RESTRICT,
  FOREIGN KEY (parameter_set_id) REFERENCES parameter_sets ON DELETE RESTRICT,
  FOREIGN KEY (cache_config_id) REFERENCES cache_configs ON DELETE RESTRICT,
  FOREIGN KEY (requires_tag_set_id) REFERENCES tag_sets ON DELETE RESTRICT
) STRICT;
CREATE TABLE workspaces (
  id INTEGER PRIMARY KEY,
  external_id TEXT
) STRICT;
CREATE TABLE workspace_manifests (
  workspace_id INTEGER NOT NULL,
  module TEXT NOT NULL,
  manifest_id INTEGER,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE,
  FOREIGN KEY (manifest_id) REFERENCES manifests ON DELETE CASCADE
) STRICT;
CREATE TABLE workspace_states (
  workspace_id INTEGER NOT NULL,
  state INTEGER NOT NULL, -- 0: active, 1: paused, 2: archived
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE
) STRICT;
CREATE TABLE workspace_names (
  workspace_id INTEGER NOT NULL,
  name TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE
) STRICT;
CREATE TABLE workspace_bases (
  workspace_id INTEGER NOT NULL,
  base_workspace_id INTEGER,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE,
  FOREIGN KEY (base_workspace_id) REFERENCES workspaces ON DELETE CASCADE
) STRICT;
CREATE TABLE launchers (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  type INTEGER NOT NULL,
  config TEXT NOT NULL
) STRICT;
CREATE TABLE pool_definitions (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  launcher_id INTEGER,
  provides_tag_set_id INTEGER, accepts_tag_set_id INTEGER REFERENCES tag_sets ON DELETE RESTRICT,
  FOREIGN KEY (launcher_id) REFERENCES launchers ON DELETE RESTRICT,
  FOREIGN KEY (provides_tag_set_id) REFERENCES tag_sets ON DELETE RESTRICT
) STRICT;
CREATE TABLE pool_definition_modules (
  pool_definition_id INTEGER NOT NULL,
  pattern TEXT NOT NULL,
  FOREIGN KEY (pool_definition_id) REFERENCES pool_definitions ON DELETE CASCADE
) STRICT;
CREATE TABLE pools (
  id INTEGER PRIMARY KEY,
  external_id TEXT,
  workspace_id INTEGER NOT NULL,
  name TEXT NOT NULL,
  pool_definition_id INTEGER,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE,
  FOREIGN KEY (pool_definition_id) REFERENCES pool_definitions ON DELETE RESTRICT
) STRICT;
CREATE TABLE workers (
  id INTEGER PRIMARY KEY,
  external_id TEXT,
  pool_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (pool_id) REFERENCES pools ON DELETE CASCADE
) STRICT;
CREATE TABLE worker_launch_results (
  worker_id INTEGER PRIMARY KEY,
  data BLOB,
  error TEXT,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (worker_id) REFERENCES workers,
  CHECK (
    data IS NULL
    OR error IS NULL
  )
) STRICT;
CREATE TABLE worker_states (
  worker_id INTEGER NOT NULL,
  state INTEGER NOT NULL, -- 0: active, 1: paused, 2: draining
  -- TODO: reason? (0: user, 1: scaling down?, 2: config update?)
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (worker_id) REFERENCES workers
) STRICT;
CREATE TABLE worker_stops (
  id INTEGER PRIMARY KEY,
  worker_id INTEGER NOT NULL,
  -- TODO: reason? (manual, scaling down, pool removed, ?)
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (worker_id) REFERENCES workers
) STRICT;
CREATE TABLE worker_stop_results (
  worker_stop_id INTEGER PRIMARY KEY,
  error TEXT,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (worker_stop_id) REFERENCES worker_stops
) STRICT;
CREATE TABLE worker_logs (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  content TEXT NOT NULL
) STRICT;
CREATE TABLE worker_deactivations (
  worker_id INTEGER PRIMARY KEY,
  error TEXT,
  worker_log_id INTEGER,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (worker_id) REFERENCES workers,
  FOREIGN KEY (worker_log_id) REFERENCES worker_logs ON DELETE RESTRICT
) STRICT;
CREATE TABLE sessions (
  id INTEGER PRIMARY KEY,
  external_id TEXT NOT NULL UNIQUE,
  workspace_id INTEGER NOT NULL,
  worker_id INTEGER,
  provides_tag_set_id INTEGER,
  activation_timeout INTEGER,
  reconnection_timeout INTEGER,
  secret_hash BLOB,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL, accepts_tag_set_id INTEGER REFERENCES tag_sets ON DELETE RESTRICT,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE,
  FOREIGN KEY (worker_id) REFERENCES workers ON DELETE RESTRICT,
  FOREIGN KEY (provides_tag_set_id) REFERENCES tag_sets ON DELETE RESTRICT
) STRICT;
CREATE TABLE session_activations (
  session_id INTEGER PRIMARY KEY,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (session_id) REFERENCES sessions ON DELETE CASCADE
) STRICT;
CREATE TABLE session_expirations (
  session_id INTEGER PRIMARY KEY,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (session_id) REFERENCES sessions ON DELETE CASCADE
) STRICT;
CREATE TABLE execution_refs (
  id INTEGER PRIMARY KEY,
  run_external_id TEXT NOT NULL,
  step_number INTEGER NOT NULL,
  attempt INTEGER NOT NULL,
  module TEXT,
  target TEXT,
  UNIQUE(run_external_id, step_number, attempt)
) STRICT;
CREATE TABLE runs (
  id INTEGER PRIMARY KEY,
  external_id TEXT NOT NULL UNIQUE,
  parent_ref_id INTEGER,
  idempotency_key BLOB,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL, requires_tag_set_id INTEGER REFERENCES tag_sets ON DELETE RESTRICT, memo INTEGER,
  FOREIGN KEY (parent_ref_id) REFERENCES execution_refs ON DELETE SET NULL
) STRICT;
CREATE TABLE steps (
  id INTEGER PRIMARY KEY,
  number INTEGER,
  run_id INTEGER NOT NULL,
  parent_id INTEGER, -- TODO: remove?
  module TEXT NOT NULL,
  target TEXT NOT NULL,
  type INTEGER NOT NULL,
  priority INTEGER NOT NULL, -- TODO: move to executions?
  wait_for INTEGER NOT NULL,
  cache_config_id INTEGER,
  cache_key BLOB,
  defer_key BLOB,
  memo_key BLOB,
  retry_limit INTEGER NOT NULL,
  retry_backoff_min INTEGER NOT NULL,
  retry_backoff_max INTEGER NOT NULL,
  recurrent INTEGER NOT NULL DEFAULT 0,
  delay INTEGER NOT NULL DEFAULT 0,
  requires_tag_set_id INTEGER,
  created_at INTEGER NOT NULL, timeout INTEGER NOT NULL DEFAULT 0, streams_buffer INTEGER, streams_timeout_ms INTEGER,
  FOREIGN KEY (run_id) REFERENCES runs ON DELETE CASCADE,
  FOREIGN KEY (parent_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (cache_config_id) REFERENCES cache_configs ON DELETE RESTRICT,
  FOREIGN KEY (requires_tag_set_id) REFERENCES tag_sets ON DELETE RESTRICT
) STRICT;
CREATE TABLE step_arguments (
  step_id INTEGER NOT NULL,
  position INTEGER NOT NULL,
  value_id INTEGER NOT NULL,
  PRIMARY KEY (step_id, position),
  FOREIGN KEY (step_id) REFERENCES steps ON DELETE CASCADE,
  FOREIGN KEY (value_id) REFERENCES values_ ON DELETE RESTRICT
) STRICT;
CREATE TABLE executions (
  id INTEGER PRIMARY KEY,
  step_id INTEGER NOT NULL,
  attempt INTEGER NOT NULL,
  workspace_id INTEGER NOT NULL,
  execute_after INTEGER,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  UNIQUE (step_id, attempt),
  FOREIGN KEY (step_id) REFERENCES steps ON DELETE CASCADE,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE
) STRICT;
CREATE TABLE assets (
  id INTEGER PRIMARY KEY,
  external_id TEXT NOT NULL UNIQUE,
  name TEXT,
  hash BLOB NOT NULL UNIQUE
) STRICT;
CREATE TABLE asset_entries (
  entry_id INTEGER PRIMARY KEY,
  asset_id INTEGER NOT NULL,
  path TEXT NOT NULL,
  blob_id INTEGER NOT NULL,
  UNIQUE (asset_id, path),
  FOREIGN KEY (asset_id) REFERENCES assets ON DELETE CASCADE,
  FOREIGN KEY (blob_id) REFERENCES blobs ON DELETE RESTRICT
) STRICT;
CREATE TABLE asset_entry_metadata (
  asset_entry_id INTEGER NOT NULL,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  PRIMARY KEY (asset_entry_id, key),
  FOREIGN KEY (asset_entry_id) REFERENCES asset_entries ON DELETE CASCADE
) STRICT;
CREATE TABLE execution_assets (
  execution_id INTEGER NOT NULL,
  asset_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (execution_id, asset_id),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (asset_id) REFERENCES assets ON DELETE CASCADE
) STRICT;
CREATE TABLE groups (
  execution_id INTEGER NOT NULL,
  group_id INTEGER NOT NULL,
  name TEXT,
  PRIMARY KEY (execution_id, group_id),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE
) STRICT;
CREATE TABLE children (
  parent_id INTEGER NOT NULL,
  child_id INTEGER NOT NULL,
  group_id INTEGER,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (parent_id, child_id),
  FOREIGN KEY (parent_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (child_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (parent_id, group_id) REFERENCES groups ON DELETE SET NULL
) STRICT;
CREATE TABLE assignments (
  execution_id INTEGER PRIMARY KEY,
  session_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (session_id) REFERENCES sessions ON DELETE CASCADE
) STRICT;
CREATE TABLE result_dependencies (
  execution_id INTEGER NOT NULL,
  dependency_ref_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (execution_id, dependency_ref_id),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (dependency_ref_id) REFERENCES execution_refs ON DELETE RESTRICT
) STRICT;
CREATE TABLE asset_dependencies (
  execution_id INTEGER NOT NULL,
  asset_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (execution_id, asset_id),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (asset_id) REFERENCES assets ON DELETE RESTRICT
) STRICT;
CREATE TABLE heartbeats (
  id INTEGER PRIMARY KEY,
  execution_id INTEGER NOT NULL,
  status INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE
) STRICT;
CREATE TABLE blobs (
  id INTEGER PRIMARY KEY,
  key TEXT NOT NULL UNIQUE,
  size INTEGER NOT NULL
) STRICT;
CREATE TABLE fragment_formats (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE) STRICT;
CREATE TABLE fragments (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  format_id INTEGER NOT NULL,
  blob_id INTEGER NOT NULL,
  FOREIGN KEY (format_id) REFERENCES fragment_formats ON DELETE RESTRICT,
  FOREIGN KEY (blob_id) REFERENCES blobs ON DELETE RESTRICT
) STRICT;
CREATE TABLE fragment_metadata (
  fragment_id INTEGER NOT NULL,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  PRIMARY KEY (fragment_id, key),
  FOREIGN KEY (fragment_id) REFERENCES fragments ON DELETE CASCADE
) STRICT;
CREATE TABLE values_ (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  content BLOB,
  blob_id INTEGER,
  FOREIGN KEY (blob_id) REFERENCES blobs ON DELETE RESTRICT,
  CHECK ((content IS NULL) != (blob_id IS NULL))
) STRICT;
CREATE TABLE errors (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  type TEXT NOT NULL,
  message TEXT NOT NULL
) STRICT;
CREATE TABLE error_frames (
  error_id INTEGER NOT NULL,
  depth INTEGER NOT NULL,
  file TEXT NOT NULL,
  line INTEGER NOT NULL,
  name TEXT,
  code TEXT,
  PRIMARY KEY (error_id, depth),
  FOREIGN KEY (error_id) REFERENCES errors ON DELETE CASCADE
) STRICT;
CREATE TABLE tokens (
  id INTEGER PRIMARY KEY,
  external_id TEXT NOT NULL UNIQUE,
  token_hash TEXT NOT NULL UNIQUE,
  name TEXT,
  workspaces TEXT,  -- JSON array of workspace patterns, NULL for all workspaces
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  created_at INTEGER NOT NULL,
  expires_at INTEGER,
  revoked_at INTEGER
) STRICT;
CREATE TABLE principals (
  id INTEGER PRIMARY KEY,
  user_external_id TEXT UNIQUE,  -- For users (from JWT sub claim), NULL for tokens
  token_id INTEGER UNIQUE REFERENCES tokens ON DELETE CASCADE,
  CHECK ((user_external_id IS NOT NULL AND token_id IS NULL) OR (user_external_id IS NULL AND token_id IS NOT NULL))
) STRICT;
CREATE TABLE metrics (
  id INTEGER PRIMARY KEY,
  execution_id INTEGER NOT NULL REFERENCES executions(id),
  key TEXT NOT NULL,
  "group" TEXT,
  scale TEXT,
  units TEXT,
  progress BOOLEAN NOT NULL DEFAULT 0,
  lower REAL,
  upper REAL,
  group_units TEXT,
  group_lower REAL,
  group_upper REAL,
  created_at INTEGER NOT NULL,
  UNIQUE(execution_id, key)
);
CREATE TABLE pool_states (
  pool_name TEXT NOT NULL,
  workspace_id INTEGER NOT NULL,
  state INTEGER NOT NULL, -- 0: active, 1: disabled
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE
) STRICT;
CREATE TABLE input_schemas (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  schema TEXT NOT NULL
) STRICT;
CREATE TABLE input_prompts (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  template TEXT NOT NULL
) STRICT;
CREATE TABLE input_prompt_placeholders (
  prompt_id INTEGER NOT NULL,
  placeholder TEXT NOT NULL,
  value_id INTEGER NOT NULL,
  PRIMARY KEY (prompt_id, placeholder),
  FOREIGN KEY (prompt_id) REFERENCES input_prompts ON DELETE CASCADE,
  FOREIGN KEY (value_id) REFERENCES values_ ON DELETE RESTRICT
) STRICT;
CREATE TABLE inputs (
  id INTEGER PRIMARY KEY,
  run_id INTEGER NOT NULL,
  number INTEGER NOT NULL,
  workspace_id INTEGER NOT NULL,
  key TEXT,
  prompt_id INTEGER NOT NULL,
  schema_id INTEGER,
  title TEXT,
  actions TEXT,
  initial TEXT,
  requires_tag_set_id INTEGER,
  created_at INTEGER NOT NULL,
  UNIQUE (run_id, number),
  FOREIGN KEY (run_id) REFERENCES runs ON DELETE CASCADE,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE CASCADE,
  FOREIGN KEY (prompt_id) REFERENCES input_prompts ON DELETE RESTRICT,
  FOREIGN KEY (schema_id) REFERENCES input_schemas ON DELETE RESTRICT,
  FOREIGN KEY (requires_tag_set_id) REFERENCES tag_sets ON DELETE RESTRICT
) STRICT;
CREATE TABLE execution_inputs (
  execution_id INTEGER NOT NULL,
  input_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (execution_id, input_id),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (input_id) REFERENCES inputs ON DELETE RESTRICT
) STRICT;
CREATE TABLE input_responses (
  input_id INTEGER PRIMARY KEY,
  type INTEGER NOT NULL CHECK (type IN (1, 2, 3)),
  value TEXT,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (input_id) REFERENCES inputs ON DELETE CASCADE
) STRICT;
CREATE TABLE "value_references" (
  value_id INTEGER NOT NULL,
  position INTEGER NOT NULL,
  fragment_id INTEGER,
  execution_ref_id INTEGER,
  asset_id INTEGER,
  input_id INTEGER,
  PRIMARY KEY (value_id, position),
  FOREIGN KEY (value_id) REFERENCES values_ ON DELETE CASCADE,
  FOREIGN KEY (fragment_id) REFERENCES fragments ON DELETE RESTRICT,
  FOREIGN KEY (execution_ref_id) REFERENCES execution_refs ON DELETE RESTRICT,
  FOREIGN KEY (asset_id) REFERENCES assets ON DELETE RESTRICT,
  FOREIGN KEY (input_id) REFERENCES inputs ON DELETE RESTRICT,
  CHECK (
    (fragment_id IS NOT NULL) + (execution_ref_id IS NOT NULL) + (asset_id IS NOT NULL) + (input_id IS NOT NULL) = 1
  )
) STRICT;
CREATE TABLE input_dependencies (
  execution_id INTEGER NOT NULL,
  input_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (execution_id, input_id),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (input_id) REFERENCES inputs ON DELETE RESTRICT
) STRICT;
CREATE TABLE "results" (
  execution_id INTEGER PRIMARY KEY,
  value_id INTEGER,
  error_id INTEGER,
  retryable INTEGER,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (value_id) REFERENCES values_ ON DELETE RESTRICT,
  FOREIGN KEY (error_id) REFERENCES errors ON DELETE RESTRICT,
  CHECK ((value_id IS NULL) != (error_id IS NULL))
) STRICT;
CREATE TABLE completions (
  execution_id INTEGER PRIMARY KEY,
  kind INTEGER NOT NULL,
  successor_id INTEGER,
  successor_ref_id INTEGER,
  created_at INTEGER NOT NULL,
  created_by INTEGER REFERENCES principals ON DELETE SET NULL,
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (successor_id) REFERENCES executions ON DELETE RESTRICT,
  FOREIGN KEY (successor_ref_id) REFERENCES execution_refs ON DELETE RESTRICT
) STRICT;
CREATE TABLE streams (
  id INTEGER PRIMARY KEY,
  step_id INTEGER NOT NULL,
  workspace_id INTEGER NOT NULL,
  `index` INTEGER NOT NULL,
  position INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  UNIQUE (step_id, `index`),
  FOREIGN KEY (step_id) REFERENCES steps ON DELETE CASCADE,
  FOREIGN KEY (workspace_id) REFERENCES workspaces ON DELETE RESTRICT
) STRICT;
CREATE TABLE stream_registrations (
  stream_id INTEGER NOT NULL,
  execution_id INTEGER NOT NULL,
  -- Producer-side backpressure budget. NULL opts out of flow control
  -- (producer emits freely). Integer N means the producer may run up to N
  -- items ahead of the slowest consumer's acknowledged position; N=0 is
  -- strict lockstep.
  buffer INTEGER,
  -- Idle-timeout budget in milliseconds. NULL disables the timeout.
  -- Enforced at the worker (CLI) level, per execution; persisted here so
  -- Studio can display the configured value.
  timeout_ms INTEGER,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (stream_id, execution_id),
  FOREIGN KEY (stream_id) REFERENCES streams ON DELETE CASCADE,
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE
) STRICT;
CREATE TABLE stream_items (
  stream_id INTEGER NOT NULL,
  sequence INTEGER NOT NULL,
  value_id INTEGER NOT NULL,
  execution_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (stream_id, sequence),
  FOREIGN KEY (stream_id) REFERENCES streams ON DELETE CASCADE,
  FOREIGN KEY (value_id) REFERENCES values_ ON DELETE RESTRICT,
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE
) STRICT;
CREATE TABLE stream_closures (
  stream_id INTEGER PRIMARY KEY,
  reason INTEGER NOT NULL,
  error_id INTEGER,
  execution_id INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (stream_id) REFERENCES streams ON DELETE CASCADE,
  FOREIGN KEY (error_id) REFERENCES errors ON DELETE RESTRICT,
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  CHECK ((reason = 1) = (error_id IS NOT NULL))
) STRICT;
CREATE TABLE stream_refs (
  id INTEGER PRIMARY KEY,
  run_external_id TEXT NOT NULL,
  step_number INTEGER NOT NULL,
  `index` INTEGER NOT NULL,
  module TEXT,
  target TEXT,
  UNIQUE (run_external_id, step_number, `index`)
) STRICT;
CREATE TABLE stream_dependencies (
  execution_id INTEGER NOT NULL,
  stream_ref_id INTEGER NOT NULL,
  sequence INTEGER,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (execution_id, stream_ref_id),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (stream_ref_id) REFERENCES stream_refs ON DELETE RESTRICT
) STRICT;
CREATE TABLE checkpoints (
  execution_id INTEGER NOT NULL,
  name TEXT NOT NULL,
  value_id INTEGER,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (execution_id, name),
  FOREIGN KEY (execution_id) REFERENCES executions ON DELETE CASCADE,
  FOREIGN KEY (value_id) REFERENCES values_ ON DELETE RESTRICT
) STRICT;
CREATE UNIQUE INDEX idx_workspaces_external_id ON workspaces(external_id);
CREATE INDEX idx_workspace_manifests_ws_module ON workspace_manifests(workspace_id, module, created_at);
CREATE INDEX idx_workspace_states_ws ON workspace_states(workspace_id, created_at);
CREATE INDEX idx_workspace_names_ws ON workspace_names(workspace_id, created_at);
CREATE INDEX idx_workspace_bases_ws ON workspace_bases(workspace_id, created_at);
CREATE UNIQUE INDEX idx_pools_external_id ON pools(external_id);
CREATE INDEX idx_pools_workspace_name ON pools(workspace_id, name, created_at);
CREATE UNIQUE INDEX idx_workers_external_id ON workers(external_id);
CREATE INDEX idx_worker_states_worker ON worker_states(worker_id, created_at);
CREATE INDEX idx_worker_stops_worker ON worker_stops(worker_id, created_at);
CREATE INDEX runs_idempotency_key ON runs(idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE UNIQUE INDEX steps_initial_step ON steps (run_id)
WHERE
  parent_id IS NULL;
CREATE INDEX steps_cache_key ON steps (cache_key);
CREATE INDEX idx_steps_run_id ON steps(run_id, number);
CREATE INDEX idx_steps_parent_id ON steps(parent_id);
CREATE INDEX idx_steps_module_target ON steps(module, target, type);
CREATE INDEX idx_steps_memo_key ON steps(memo_key);
CREATE INDEX idx_executions_workspace_id ON executions(workspace_id);
CREATE INDEX idx_heartbeats_execution_id ON heartbeats(execution_id);
CREATE INDEX idx_pool_states_ws_name ON pool_states(workspace_id, pool_name, created_at);
CREATE INDEX idx_inputs_key ON inputs(key) WHERE key IS NOT NULL;
CREATE INDEX idx_inputs_run_id ON inputs(run_id);
CREATE INDEX idx_inputs_run_workspace_key ON inputs(run_id, workspace_id, key) WHERE key IS NOT NULL;
CREATE INDEX idx_completions_successor_id ON completions(successor_id);
CREATE INDEX idx_completions_successor_ref_id ON completions(successor_ref_id);
CREATE INDEX idx_streams_step_workspace_position ON streams(step_id, workspace_id, position);
CREATE INDEX idx_stream_registrations_execution_id ON stream_registrations(execution_id);
CREATE INDEX idx_executions_step_workspace ON executions(step_id, workspace_id, attempt);
INSERT INTO "schema_migrations" VALUES (1);
INSERT INTO "schema_migrations" VALUES (2);
INSERT INTO "schema_migrations" VALUES (3);
INSERT INTO "schema_migrations" VALUES (4);
INSERT INTO "schema_migrations" VALUES (5);
INSERT INTO "tag_sets" VALUES (1, X'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');
INSERT INTO "parameter_sets" VALUES (1, X'62dad4e752fbb38b5e190122d7ff3a3abf8d3129e131cfa1c101ea856ada3b5b');
INSERT INTO "parameter_sets" VALUES (2, X'd8b3d2de3fadbf8621c58e319a622d7f840106eafa2ef15f90115de343d0304f');
INSERT INTO "parameter_set_items" VALUES (1, 0, 'x', NULL, '<class ''int''>');
INSERT INTO "parameter_set_items" VALUES (2, 0, 'thing', NULL, '<class ''str''>');
INSERT INTO "manifests" VALUES (1, X'0f8fa47239ddb5f4727a80c63659a57475de3ca428612e85d5916ad8f145ddfd');
INSERT INTO "cache_configs" VALUES (1, X'e8a4b2ee7ede79a3afb332b5b6cc3d952a65fd8cffb897f5d18016577c33d7cc', '*', NULL, NULL, NULL);
INSERT INTO "workflows" VALUES (1, 1, 'compute', 1, NULL, 0, NULL, NULL, 0, 0, 0, 0, 0, 1, 0, NULL, NULL, NULL);
INSERT INTO "workflows" VALUES (2, 1, 'gated', 2, NULL, 0, NULL, NULL, 0, 0, 0, 0, 0, 1, 0, NULL, NULL, NULL);
INSERT INTO "workspaces" VALUES (1, 'W5Qt');
INSERT INTO "workspace_manifests" VALUES (1, 'flows', 1, 1795279470071, NULL);
INSERT INTO "workspace_states" VALUES (1, 0, 1795279469961, NULL);
INSERT INTO "workspace_names" VALUES (1, 'main', 1795279469961, NULL);
INSERT INTO "workspace_bases" VALUES (1, NULL, 1795279469961, NULL);
INSERT INTO "sessions" VALUES (1, 'Lw5V5YdcHGR3G', 1, NULL, NULL, 600000, 30000, X'5ae947e1e1039f9f20104f266a6c47e06817d1ea475cbf306a75f9d561e48d28', 1795279470072, NULL, NULL);
INSERT INTO "session_activations" VALUES (1, 1795279470317);
INSERT INTO "execution_refs" VALUES (1, 'R9KP', 2, 1, 'flows', 'square');
INSERT INTO "runs" VALUES (1, 'R9KP', NULL, NULL, 1795279473985, NULL, NULL, NULL);
INSERT INTO "runs" VALUES (2, 'RbYr', NULL, NULL, 1795279474025, NULL, NULL, NULL);
INSERT INTO "runs" VALUES (3, 'R5y6', NULL, NULL, 1795279477059, NULL, NULL, NULL);
INSERT INTO "steps" VALUES (1, 1, 1, NULL, 'flows', 'compute', 1, 0, 0, NULL, NULL, NULL, NULL, 0, 0, 0, 0, 0, NULL, 1795279473985, 0, NULL, NULL);
INSERT INTO "steps" VALUES (2, 2, 1, 1, 'flows', 'square', 0, 0, 0, 1, X'4822941bf0ad0d99d0d440064d226edcac821249e359137eb27fbb3b7c22509c', NULL, NULL, 0, 0, 0, 0, 0, NULL, 1795279474008, 0, NULL, NULL);
INSERT INTO "steps" VALUES (3, 1, 2, NULL, 'flows', 'gated', 1, 0, 0, NULL, NULL, NULL, NULL, 0, 0, 0, 0, 0, NULL, 1795279474025, 0, NULL, NULL);
INSERT INTO "steps" VALUES (4, 1, 3, NULL, 'flows', 'compute', 1, 0, 0, NULL, NULL, NULL, NULL, 0, 0, 0, 0, 0, NULL, 1795279477059, 0, NULL, NULL);
INSERT INTO "step_arguments" VALUES (1, 0, 1);
INSERT INTO "step_arguments" VALUES (2, 0, 1);
INSERT INTO "step_arguments" VALUES (3, 0, 4);
INSERT INTO "step_arguments" VALUES (4, 0, 5);
INSERT INTO "executions" VALUES (1, 1, 1, 1, NULL, 1795279473985, NULL);
INSERT INTO "executions" VALUES (2, 2, 1, 1, NULL, 1795279474008, NULL);
INSERT INTO "executions" VALUES (3, 3, 1, 1, NULL, 1795279474025, NULL);
INSERT INTO "executions" VALUES (4, 3, 2, 1, NULL, 1795279474054, NULL);
INSERT INTO "executions" VALUES (5, 4, 1, 1, NULL, 1795279477059, NULL);
INSERT INTO "children" VALUES (1, 2, NULL, 1795279474008);
INSERT INTO "assignments" VALUES (1, 1, 1795279474001);
INSERT INTO "assignments" VALUES (2, 1, 1795279474014);
INSERT INTO "assignments" VALUES (3, 1, 1795279474026);
INSERT INTO "result_dependencies" VALUES (1, 1, 1795279474015);
INSERT INTO "values_" VALUES (1, X'def623e539be18ca61118ac894a09b7b65ce73d6346e2c4c61647c87cf262f16', X'33', NULL);
INSERT INTO "values_" VALUES (2, X'54fe9ff3666ec3b4ca39f1e01497a9a1888a3223849d698b391482fe9ece8941', X'39', NULL);
INSERT INTO "values_" VALUES (3, X'0b97d61098cd197587064137c640ced7b4598a603b2325dffdceff242277cfdd', X'3130', NULL);
INSERT INTO "values_" VALUES (4, X'262b5a5f73afcdd85458e6990fcb054d2b5e744e47378a177ac5c2ac0d7c260e', X'226465706c6f7922', NULL);
INSERT INTO "values_" VALUES (5, X'c93e12070552a2c4b4147a8ba40fe7aa50484fec54ad68d658c0eb695ac0d51e', X'34', NULL);
INSERT INTO "input_schemas" VALUES (1, X'644595857f568d17df101cbd4b9a79a42bea5c26040187875146355cfdd4eda7', '{"type": "integer"}');
INSERT INTO "input_prompts" VALUES (1, X'7285e3c06d6baf975998ad40c12f2d09507d8ca6fe553ea190b4bdefd3253a7d', 'Value for {thing}?');
INSERT INTO "input_prompt_placeholders" VALUES (1, 'thing', 4);
INSERT INTO "inputs" VALUES (1, 2, 1, 1, 'bef154e705a870ee', 1, 1, 'Approval', NULL, NULL, NULL, 1795279474052);
INSERT INTO "execution_inputs" VALUES (3, 1, 1795279474052);
INSERT INTO "input_dependencies" VALUES (3, 1, 1795279474054);
INSERT INTO "input_dependencies" VALUES (4, 1, 1795279474054);
INSERT INTO "results" VALUES (1, 3, NULL, NULL, 1795279474017);
INSERT INTO "results" VALUES (2, 2, NULL, NULL, 1795279474016);
INSERT INTO "completions" VALUES (1, 0, NULL, NULL, 1795279474053, NULL);
INSERT INTO "completions" VALUES (2, 0, NULL, NULL, 1795279474053, NULL);
INSERT INTO "completions" VALUES (3, 6, 4, NULL, 1795279474054, NULL);
INSERT INTO "tokens" VALUES (1, 'Tk1', '3eb1bd439947eb762998e566ccc2e099c791118b2f40579cc4f7da2b5061b7f9', 'ci', NULL, NULL, 1795280000, NULL, NULL);
