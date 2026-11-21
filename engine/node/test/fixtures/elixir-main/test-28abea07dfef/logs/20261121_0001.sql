CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY) STRICT;
CREATE TABLE templates (
  id INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  template TEXT NOT NULL
) STRICT;
CREATE TABLE messages (
  id INTEGER PRIMARY KEY,
  run_id TEXT NOT NULL,
  execution_id TEXT NOT NULL,
  workspace_id TEXT NOT NULL,
  timestamp INTEGER NOT NULL,
  level INTEGER NOT NULL,
  template_id INTEGER REFERENCES templates(id),
  values_json TEXT,
  created_at INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_messages_run_workspace_ts ON messages(run_id, workspace_id, timestamp);
CREATE INDEX idx_messages_execution_ts ON messages(execution_id, timestamp);
CREATE INDEX idx_messages_created ON messages(created_at);
INSERT INTO "schema_migrations" VALUES (1);
