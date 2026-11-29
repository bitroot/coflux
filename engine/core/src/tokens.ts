// Service tokens: created with a grant no wider than their creator's, and revoked
// by their creator or by someone with full access. A revoked token is kept, but
// nothing finds it.

import {
  type Access,
  containsAny,
  parsePrincipal,
  principalJson,
  signToken,
  validScope,
} from "./auth.ts";
import { sha256, toHex } from "./hash.ts";
import type { State } from "./state.ts";
import type { Json } from "./topics.ts";

const EXTERNAL_ID_LENGTH = 12;

export const seconds = (state: State) => Math.floor(state.now() / 1000);

// A non-empty list of scopes, without repeats.
export function parseScopes(value: Json | undefined): string[] | null {
  if (!Array.isArray(value) || value.length === 0 || !value.every(validScope)) return null;
  return [...new Set(value as string[])];
}

// Whether a grant can hand on these scopes: each has to be contained whole by
// one it holds. Holding a workspace inside a scope is not holding the scope.
export const grants = (access: Access, scopes: string[]) =>
  scopes.every((scope) => containsAny(access.workspaces, scope));

export function createToken(
  state: State,
  access: Access,
  name: string | null,
  requested: string[] | null,
): { token: string; tokenId: number; externalId: string } {
  // Without workspaces of its own, a token has its creator's.
  const workspaces =
    requested ?? (access.workspaces.includes("*") ? null : access.workspaces);
  const random = toHex(state.host.random(16));
  const externalId = state.generateId("", "tokens", EXTERNAL_ID_LENGTH);
  const { id } = state.sql.get<{ id: number }>(
    `INSERT INTO tokens (external_id, token_hash, name, workspaces, created_by, created_at)
     VALUES (?, ?, ?, ?, ?, ?) RETURNING id`,
    externalId,
    sha256(random),
    name,
    workspaces && JSON.stringify(workspaces),
    principalJson(access.principal),
    seconds(state),
  )!;
  state.topics.touch("tokens", externalId);
  return { token: `cflx_${random}${signToken(state, random)}`, tokenId: id, externalId };
}

export function revokeToken(
  state: State,
  access: Access,
  externalId: string,
): "ok" | "not_found" | "forbidden" {
  const row = state.sql.get<{ id: number; created_by: string | null }>(
    "SELECT id, created_by FROM tokens WHERE external_id = ?",
    externalId,
  );
  if (!row) return "not_found";
  const creator = row.created_by && (JSON.parse(row.created_by) as Json);
  const own =
    access.principal !== null &&
    JSON.stringify(creator) === JSON.stringify(access.principal);
  if (!access.workspaces.includes("*") && !own) return "forbidden";
  state.sql.run("UPDATE tokens SET revoked_at = ? WHERE id = ?", seconds(state), row.id);
  state.topics.touch("tokens", externalId);
  state.topics.revoke(externalId);
  state.effects.push({ type: "revoke", token: externalId });
  return "ok";
}

interface TokenRow {
  id: number;
  external_id: string;
  name: string | null;
  workspaces: string | null;
  created_by: string | null;
  created_at: number;
  expires_at: number | null;
}

function tokenValue(row: TokenRow): Json {
  return {
    id: row.id,
    externalId: row.external_id,
    name: row.name,
    workspaces: row.workspaces ? (JSON.parse(row.workspaces) as Json) : null,
    createdAt: row.created_at,
    expiresAt: row.expires_at,
    createdBy: parsePrincipal(row.created_by),
  };
}

// The tokens that are live, as far as a grant can see: those it could have
// created itself.
export function tokensTopic(state: State, scopes: string[]) {
  const access: Access = { type: "none", workspaces: scopes, principal: null };
  const visible = (row: TokenRow) =>
    grants(access, row.workspaces ? JSON.parse(row.workspaces) : ["*"]);
  const COLUMNS = "id, external_id, name, workspaces, created_by, created_at, expires_at";
  return {
    root: [],
    full: () => {
      const value: { [id: string]: Json } = {};
      for (const row of state.sql.all<TokenRow>(
        `SELECT ${COLUMNS} FROM tokens WHERE revoked_at IS NULL`,
      )) {
        if (visible(row)) value[row.external_id] = tokenValue(row);
      }
      return value;
    },
    part: (id: string) => {
      const row = state.sql.get<TokenRow>(
        `SELECT ${COLUMNS} FROM tokens WHERE external_id = ? AND revoked_at IS NULL`,
        id,
      );
      return row && visible(row) ? tokenValue(row) : undefined;
    },
  };
}
