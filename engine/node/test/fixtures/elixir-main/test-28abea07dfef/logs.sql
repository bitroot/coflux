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
INSERT INTO "templates" VALUES (1, X'1b5b379dbcddb8dab3545045a0d8e7a0e1695eeaffbd519025cf153422117722', 'old_message');
INSERT INTO "templates" VALUES (2, X'48996e687b6e9466e716d0702baa82dfda8b52cfb962f91ebe57137d811d378d', 'new_message');
INSERT INTO "messages" VALUES (1, 'RvPW', 'RvPW:1:1', 'WCCN', 1795277779905, 2, 1, NULL, 1795277780906);
INSERT INTO "messages" VALUES (2, 'Rsg6', 'Rsg6:1:1', 'WCCN', 1795277781567, 2, 2, NULL, 1795277782074);
