CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY) STRICT;
CREATE TABLE tokens (
  id INTEGER PRIMARY KEY,
  external_id TEXT NOT NULL UNIQUE,
  token_hash TEXT NOT NULL UNIQUE,
  name TEXT,
  workspaces TEXT,  -- JSON array of workspace patterns, NULL for all workspaces
  created_by_type TEXT,  -- 'user' or 'token'
  created_by_external_id TEXT,
  created_at INTEGER NOT NULL,
  expires_at INTEGER,
  revoked_at INTEGER,
  CHECK ((created_by_type IS NULL) = (created_by_external_id IS NULL))
) STRICT;
CREATE TABLE secrets (
  id INTEGER PRIMARY KEY,
  workspaces TEXT NOT NULL,
  name TEXT NOT NULL,
  version INTEGER NOT NULL,
  key_id TEXT NOT NULL,
  nonce BLOB NOT NULL,
  ciphertext BLOB NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  updated_by_type TEXT,  -- 'user' or 'token'
  updated_by_external_id TEXT,
  UNIQUE (workspaces, name),
  CHECK ((updated_by_type IS NULL) = (updated_by_external_id IS NULL))
) STRICT;
INSERT INTO "schema_migrations" VALUES (1);
INSERT INTO "schema_migrations" VALUES (2);
