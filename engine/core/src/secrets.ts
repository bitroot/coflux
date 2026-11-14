// Secrets: values a pool needs that mustn't appear in its configuration. Each is
// encrypted with a key derived from the engine's secret, and bound to its name,
// scope, version and project, so a ciphertext moved to another row won't decrypt.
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

// Every scope has to be one the caller could hand on, and none is written
// unless all of them are.
export function setSecret(
  state: State,
  access: Access,
  scopes: string[],
  name: string,
  value: string,
): { workspaces: string; version: number }[] | "forbidden" | "no_secret" {
  if (!grants(access, scopes)) return "forbidden";
  const key = encryptionKey(state);
  if (!key) return "no_secret";
  const now = seconds(state);
  return scopes.map((scope) => {
    const existing = state.sql.get<{ version: number }>(
      "SELECT version FROM secrets WHERE name = ? AND scope = ?",
      name,
      scope,
    );
    const version = (existing?.version ?? 0) + 1;
    const nonce = state.host.random(NONCE_BYTES);
    const sealed = aesGcmEncrypt(key, nonce, utf8(value), aad(state, scope, name, version));
    state.sql.run(
      `INSERT INTO secrets
         (name, scope, version, nonce, ciphertext, created_at, updated_at, updated_by)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (name, scope) DO UPDATE SET version = excluded.version,
         nonce = excluded.nonce, ciphertext = excluded.ciphertext,
         updated_at = excluded.updated_at, updated_by = excluded.updated_by`,
      name,
      scope,
      version,
      nonce,
      sealed,
      now,
      now,
      principalJson(access.principal),
    );
    state.topics.touch("secrets", `${name}@${scope}`);
    return { workspaces: scope, version };
  });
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
    const found = state.sql.get(
      "DELETE FROM secrets WHERE name = ? AND scope = ? RETURNING version",
      name,
      scope,
    );
    if (found) state.topics.touch("secrets", `${name}@${scope}`);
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
}

function nearest(state: State, workspace: string, name: string): SecretRow | undefined {
  let best: SecretRow | undefined;
  for (const row of state.sql.all<SecretRow>(
    "SELECT name, scope, version, nonce, ciphertext FROM secrets WHERE name = ?",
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

interface ListedRow {
  name: string;
  scope: string;
  version: number;
  created_at: number;
  updated_at: number;
  updated_by: string | null;
}

const listed = (row: ListedRow): Json => ({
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
  const COLUMNS = "name, scope, version, created_at, updated_at, updated_by";
  return {
    root: [],
    full: () => {
      const value: { [key: string]: Json } = {};
      for (const row of state.sql.all<ListedRow>(`SELECT ${COLUMNS} FROM secrets`)) {
        if (grants(access, [row.scope])) value[`${row.name}@${row.scope}`] = listed(row);
      }
      return value;
    },
    part: (key: string) => {
      const at = key.lastIndexOf("@");
      const row = state.sql.get<ListedRow>(
        `SELECT ${COLUMNS} FROM secrets WHERE name = ? AND scope = ?`,
        key.slice(0, at),
        key.slice(at + 1),
      );
      return row && grants(access, [row.scope]) ? listed(row) : undefined;
    },
  };
}
