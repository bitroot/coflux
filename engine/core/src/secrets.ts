// Secrets: values a pool needs that mustn't appear in its configuration. Each is
// encrypted with a key derived from the engine's secret, and bound to its name,
// scope, version and project, so a ciphertext moved to another row won't decrypt.
//
// Each time one is set is a version (see the schema), and only the latest keeps
// its value: the one it replaces is cleared, as is the last when it's deleted.
//
// A secret is set for a scope. Seen from a workspace, the nearest scope that
// covers its name wins. This follows the naming hierarchy, not the base-workspace
// chain: a workspace that inherits from `production` doesn't inherit its secrets.

import { type Access, covers, parsePrincipal, principalJson, specificity } from "./auth.ts";
import { aesGcmDecrypt, aesGcmEncrypt, hkdfSha256 } from "./crypto.ts";
import { fromUtf8, utf8 } from "./hash.ts";
import type { State } from "./state.ts";
import { grants, seconds } from "./tokens.ts";
import type { Json } from "./topics.ts";

const NAME = /^[a-z0-9][a-z0-9_-]{0,63}$/i;
const MAX_VALUE_BYTES = 65_536;
const NONCE_BYTES = 12;

export const validSecretName = (name: Json | undefined): name is string =>
  typeof name === "string" && NAME.test(name);

export const validSecretValue = (value: Json | undefined): value is string =>
  typeof value === "string" && utf8(value).length <= MAX_VALUE_BYTES;

// Derived for this purpose alone, so it's never the bytes that sign anything.
function encryptionKey(state: State): Uint8Array | null {
  const { secret } = state.config;
  return secret ? hkdfSha256(secret, "coflux-secrets", "aes-256-gcm", 32) : null;
}

const aad = (state: State, scope: string, name: string, version: number) =>
  utf8(["coflux", "secret", state.config.project ?? "", scope, name, String(version)].join("\n"));

// Several at once, for values that have to change together (a key's ID and
// its secret): a launch reads a pool's secrets together, so it sees either
// all of the new values or none of them. Every scope has to be one the caller
// could hand on, and none is written unless all of them are.
export function setSecrets(
  state: State,
  access: Access,
  scopes: string[],
  values: { [name: string]: string },
): { name: string; workspaces: string; version: number }[] | "forbidden" | "no_secret" {
  if (!grants(access, scopes)) return "forbidden";
  const key = encryptionKey(state);
  if (!key) return "no_secret";
  return Object.entries(values).flatMap(([name, value]) =>
    scopes.map((scope) => {
      const version = (latestVersion(state, name, scope) ?? 0) + 1;
      const nonce = state.host.random(NONCE_BYTES);
      const sealed = aesGcmEncrypt(key, nonce, utf8(value), aad(state, scope, name, version));
      saveVersion(state, access, name, scope, version, nonce, sealed);
      return { name, workspaces: scope, version };
    }),
  );
}

const latestVersion = (state: State, name: string, scope: string) =>
  state.sql.get<{ version: number }>(
    "SELECT MAX(version) AS version FROM secret_versions WHERE name = ? AND scope = ?",
    name,
    scope,
  )?.version ?? undefined;

// Appends a version, value or none, and clears the one before.
function saveVersion(
  state: State,
  access: Access,
  name: string,
  scope: string,
  version: number,
  nonce: Uint8Array | null,
  sealed: Uint8Array | null,
): void {
  const now = seconds(state);
  state.sql.run(
    "INSERT INTO secrets (name, scope, created_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
    name,
    scope,
    now,
  );
  state.sql.run(
    `UPDATE secret_versions SET nonce = NULL, ciphertext = NULL
     WHERE name = ? AND scope = ? AND version = ? AND ciphertext IS NOT NULL`,
    name,
    scope,
    version - 1,
  );
  state.sql.run(
    `INSERT INTO secret_versions (name, scope, version, nonce, ciphertext, created_at, created_by)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
    name,
    scope,
    version,
    nonce,
    sealed,
    now,
    principalJson(access.principal),
  );
  state.topics.touch("secrets", `${name}@${scope}`);
}

// It's only an error for a secret to be in none of the scopes.
export function deleteSecret(
  state: State,
  access: Access,
  scopes: string[],
  name: string,
): string[] | "forbidden" | "not_found" {
  if (!grants(access, scopes)) return "forbidden";
  const deleted = scopes.filter((scope) => {
    const found = current(state, name, scope);
    if (found) saveVersion(state, access, name, scope, found.version + 1, null, null);
    return found !== undefined;
  });
  return deleted.length > 0 ? deleted : "not_found";
}

interface SecretRow {
  name: string;
  scope: string;
  version: number;
  nonce: Uint8Array;
  ciphertext: Uint8Array;
  created_at: number;
  updated_at: number;
  updated_by: string | null;
}

// Every secret as its latest version has it, leaving out those deleted. Cross,
// so that it seeks each one's latest version, not scans them all.
const SECRETS = `
  SELECT s.name, s.scope, v.version, v.nonce, v.ciphertext, s.created_at,
    v.created_at AS updated_at, v.created_by AS updated_by
  FROM secrets s
  CROSS JOIN secret_versions v ON v.name = s.name AND v.scope = s.scope
    AND v.version = (SELECT MAX(version) FROM secret_versions
      WHERE name = s.name AND scope = s.scope)
    AND v.ciphertext IS NOT NULL`;

const current = (state: State, name: string, scope: string) =>
  state.sql.get<SecretRow>(`${SECRETS} WHERE s.name = ? AND s.scope = ?`, name, scope);

type ValueRow = Pick<SecretRow, "name" | "scope" | "version" | "nonce" | "ciphertext">;

// From the index of current values alone: see the schema.
function nearest(state: State, workspace: string, name: string): ValueRow | undefined {
  let best: ValueRow | undefined;
  for (const row of state.sql.all<ValueRow>(
    `SELECT name, scope, version, nonce, ciphertext FROM secret_versions
     WHERE name = ? AND ciphertext IS NOT NULL`,
    name,
  )) {
    if (!covers(row.scope, workspace)) continue;
    if (!best || specificity(row.scope) > specificity(best.scope)) best = row;
  }
  return best;
}

export const secretExists = (state: State, workspace: string, name: string) =>
  nearest(state, workspace, name) !== undefined;

// The value as a workspace sees it. Undecryptable means the engine's secret isn't
// the one it was encrypted with, or the row has been tampered with.
export function resolveSecret(
  state: State,
  workspace: string,
  name: string,
): { value: string } | "not_found" | "undecryptable" | "no_secret" {
  const key = encryptionKey(state);
  if (!key) return "no_secret";
  const row = nearest(state, workspace, name);
  if (!row) return "not_found";
  const plain = aesGcmDecrypt(
    key,
    new Uint8Array(row.nonce),
    new Uint8Array(row.ciphertext),
    aad(state, row.scope, row.name, row.version),
  );
  return plain ? { value: fromUtf8(plain) } : "undecryptable";
}

// Created when it was first set, even if it has been deleted since.
const listed = (row: SecretRow): Json => ({
  workspaces: row.scope,
  name: row.name,
  version: row.version,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
  updatedBy: parsePrincipal(row.updated_by),
});

// Never a value. A grant sees the secrets it could have set.
export function secretsTopic(state: State, scopes: string[]) {
  const access: Access = { type: "none", workspaces: scopes, principal: null };
  return {
    root: [],
    full: () => {
      const value: { [key: string]: Json } = {};
      for (const row of state.sql.all<SecretRow>(SECRETS)) {
        if (grants(access, [row.scope])) value[`${row.name}@${row.scope}`] = listed(row);
      }
      return value;
    },
    part: (key: string) => {
      const at = key.lastIndexOf("@");
      const row = current(state, key.slice(0, at), key.slice(at + 1));
      return row && grants(access, [row.scope]) ? listed(row) : undefined;
    },
  };
}
