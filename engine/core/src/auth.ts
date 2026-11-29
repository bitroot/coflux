// Who's asking, and what they may reach.
//
// A token is one of: the super token; a service token (`cflx_...`); a session's
// token (`<id>.<secret>`), for workers; or a JWT from Studio. Each comes out as an
// Access: the workspaces it's granted, as scopes, and who it acts as.
//
// Studio's JWTs are verified against keys fetched from Studio, and fetching is
// async. The engine can't await, so the host asks first, with `studioKeysUrl`,
// whether a request needs the keys fetched, does that, and hands the result back
// as an event. They're cached in SQL. The verification itself is synchronous.

import { ed25519Verify, equalBytes, hmacSha256 } from "./crypto.ts";
import { base64UrlBytes, decodeBase64Url, sha256, toHex, utf8 } from "./hash.ts";
import type { State } from "./state.ts";
import { workspaceName } from "./workspaces.ts";
import type { Json } from "./topics.ts";

export interface Principal {
  type: "user" | "token";
  externalId: string;
}

export interface Access {
  type: "super" | "none" | "service" | "studio" | "session";
  workspaces: string[];
  principal: Principal | null;
  // When the token stops working, in milliseconds, for a socket opened with it.
  expiresAt?: number | null;
}

export const FULL_ACCESS: Access = { type: "none", workspaces: ["*"], principal: null };

// Scopes select workspaces by name: `*` for all of them, `a/*` for everything
// under `a/` (but not `a`), or a name for that workspace alone. `covers` asks
// whether a scope selects a workspace; `contains` whether it selects everything
// another scope does, which is what handing authority on takes.

const SCOPE = /^[a-z0-9][a-z0-9_/-]{0,99}$/i;

const prefixBase = (scope: string) => (scope.endsWith("/*") ? scope.slice(0, -2) : null);

export function covers(scope: string, name: string): boolean {
  if (scope === "*") return true;
  const base = prefixBase(scope);
  return base === null ? name === scope : name.startsWith(`${base}/`);
}

export function contains(outer: string, inner: string): boolean {
  if (outer === "*") return true;
  if (inner === "*") return false;
  const base = prefixBase(outer);
  if (base === null) return outer === inner;
  const innerBase = prefixBase(inner);
  return innerBase === null
    ? inner.startsWith(`${base}/`)
    : `${innerBase}/`.startsWith(`${base}/`);
}

export const coversAny = (scopes: string[], name: string) => scopes.some((s) => covers(s, name));
export const containsAny = (scopes: string[], inner: string) =>
  scopes.some((s) => contains(s, inner));

export function validScope(scope: Json | undefined): scope is string {
  if (scope === "*") return true;
  if (typeof scope !== "string") return false;
  const base = prefixBase(scope);
  if (base === null) return SCOPE.test(scope) && !scope.endsWith("/");
  return base !== "" && SCOPE.test(base);
}

// For choosing between scopes that all cover a workspace: exact beats prefix, a
// longer prefix beats a shorter one, and `*` loses to everything.
export function specificity(scope: string): number {
  if (scope === "*") return 0;
  const base = prefixBase(scope);
  return base === null ? 2_000 + scope.length : 1_000 + base.length;
}

// Unrestricted is the `*` pattern, so there's one shape to match.
const normalise = (workspaces: Json | undefined): string[] =>
  Array.isArray(workspaces) && workspaces.every((w) => typeof w === "string")
    ? workspaces.includes("*")
      ? ["*"]
      : (workspaces as string[])
    : ["*"];

export const principalJson = (principal: Principal | null): string | null =>
  principal && JSON.stringify(principal);

export const parsePrincipal = (text: string | null | undefined): Json =>
  text ? (JSON.parse(text) as Json) : null;

// Service tokens are `cflx_<random><signature>`: 32 hex characters, then the first
// 4 bytes of an HMAC over them with a key for this project, so that one meant for
// elsewhere is turned away before it's looked up.
const SERVICE_TOKEN = /^cflx_([0-9a-f]{32})([0-9a-f]{8})$/;

function projectKey(state: State): Uint8Array {
  return hmacSha256(state.config.secret!, state.config.project ?? "");
}

export function signToken(state: State, random: string): string {
  return toHex(hmacSha256(projectKey(state), random).slice(0, 4));
}

function serviceAccess(state: State, token: string): Access | null {
  const match = SERVICE_TOKEN.exec(token);
  if (!match || !state.config.secret) return null;
  const [, random, signature] = match as unknown as [string, string, string];
  if (!equalBytes(utf8(signToken(state, random)), utf8(signature))) return null;
  const row = state.sql.get<{
    external_id: string;
    workspaces: string | null;
    expires_at: number | null;
  }>(
    `SELECT external_id, workspaces, expires_at FROM tokens
     WHERE token_hash = ? AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > ?)`,
    sha256(random),
    Math.floor(state.now() / 1000),
  );
  if (!row) return null;
  return {
    type: "service",
    workspaces: normalise(row.workspaces ? (JSON.parse(row.workspaces) as Json) : null),
    principal: { type: "token", externalId: row.external_id },
    expiresAt: row.expires_at === null ? null : row.expires_at * 1000,
  };
}

function sessionAccess(state: State, token: string): Access | null {
  const [externalId, secret] = token.split(".");
  const id = state.sessionIds.get(externalId ?? "");
  const session = id === undefined ? undefined : state.sessions.get(id);
  if (!session || !secret || sha256(secret) !== session.secretHash) return null;
  const name = workspaceName(state, session.workspaceId);
  return name === undefined ? null : { type: "session", workspaces: [name], principal: null };
}

// Studio's JWTs

const KEYS_STALE_MS = 60 * 60 * 1000;
// Anyone can send a token with an unknown key id, and Studio can be down, so
// keys are fetched at most this often.
const KEYS_RETRY_MS = 1000;
const VERIFIED_LIMIT = 256;

export interface StudioKeys {
  keys: { [kid: string]: string };
  fetchedAt: number;
}

function studioKeys(state: State): StudioKeys | null {
  if (state.studioKeys === undefined) {
    const row = state.sql.get<{ keys: string; fetched_at: number }>(
      "SELECT keys, fetched_at FROM studio_keys WHERE id = 0",
    );
    state.studioKeys = row && { keys: JSON.parse(row.keys), fetchedAt: row.fetched_at };
  }
  return state.studioKeys ?? null;
}

interface Jwt {
  kid: string;
  alg: Json | undefined;
  claims: { [key: string]: Json };
  signed: string;
  signature: Uint8Array;
}

function parseJwt(token: string): Jwt | null {
  const parts = token.split(".");
  if (parts.length !== 3) return null;
  try {
    const header = JSON.parse(decodeBase64Url(parts[0]!) ?? "") as { [key: string]: Json };
    const claims = JSON.parse(decodeBase64Url(parts[1]!) ?? "") as { [key: string]: Json };
    const signature = base64UrlBytes(parts[2]!);
    if (typeof header["kid"] !== "string" || !signature || typeof claims !== "object") return null;
    return {
      kid: header["kid"],
      alg: header["alg"],
      claims,
      signed: `${parts[0]}.${parts[1]}`,
      signature,
    };
  } catch {
    return null;
  }
}

export const isJwt = (token: string) => token.split(".").length === 3;

// Whether Studio's JWTs are accepted at all.
const takesStudio = ({ config }: State) => Boolean(config.studioTeams || config.studioHost);

export function studioKeysUrl(state: State, token: string | null): string | null {
  const { studioUrl } = state.config;
  if (!takesStudio(state) || !token || !isJwt(token)) return null;
  const jwt = parseJwt(token);
  if (!jwt) return null;
  const now = state.now();
  const cached = studioKeys(state);
  const stale = !cached || now - cached.fetchedAt > KEYS_STALE_MS;
  const missing = !cached?.keys[jwt.kid];
  const tried = state.studioKeysTriedAt;
  const due = tried === null || now - tried >= KEYS_RETRY_MS;
  return (stale || missing) && due ? `${studioUrl}/.well-known/jwks.json` : null;
}

// What came back from fetching the keys. A failure keeps whatever was there.
export function studioKeysFetched(state: State, status: number, body: string): void {
  const now = state.now();
  state.studioKeysTriedAt = now;
  if (status !== 200) return;
  let parsed: { keys?: Json };
  try {
    parsed = JSON.parse(body) as { keys?: Json };
  } catch {
    return;
  }
  if (!Array.isArray(parsed.keys)) return;
  const keys: { [kid: string]: string } = {};
  for (const key of parsed.keys as { [key: string]: Json }[]) {
    const { kty, crv, kid, x } = key ?? {};
    if (kty === "OKP" && crv === "Ed25519" && typeof kid === "string" && typeof x === "string") {
      keys[kid] = x;
    }
  }
  state.sql.run(
    `INSERT INTO studio_keys (id, keys, fetched_at) VALUES (0, ?, ?)
     ON CONFLICT (id) DO UPDATE SET keys = excluded.keys, fetched_at = excluded.fetched_at`,
    JSON.stringify(keys),
    now,
  );
  state.studioKeys = { keys, fetchedAt: now };
}

// Verifying costs a few milliseconds, and Studio sends the same token with each
// request, so a token that's verified against a key is remembered. Losing this
// only costs verifying again. It's the signature that's remembered with what it
// signs, as the same claims under another one haven't been verified at all.
function verified(state: State, jwt: Jwt, key: string): boolean {
  const cacheKey = `${key}\0${jwt.signed}.${toHex(jwt.signature)}`;
  if (state.verifiedTokens.has(cacheKey)) return true;
  const publicKey = base64UrlBytes(key);
  if (!publicKey || !ed25519Verify(publicKey, utf8(jwt.signed), jwt.signature)) return false;
  if (state.verifiedTokens.size >= VERIFIED_LIMIT) state.verifiedTokens.clear();
  state.verifiedTokens.add(cacheKey);
  return true;
}

// Whether a token is for this engine: for its host, and either for a team it
// accepts (`<team>:<host>`), or for the host alone, if it takes those.
function intended(state: State, audience: string, host: string | undefined): boolean {
  const { studioTeams, studioHost } = state.config;
  if (!host) return false;
  if (studioHost && audience === host) return true;
  const separator = audience.indexOf(":");
  if (separator <= 0 || audience.slice(separator + 1) !== host) return false;
  return (studioTeams ?? []).includes(audience.slice(0, separator));
}

function studioAccess(state: State, token: string, host: string | undefined): Access | null {
  const { studioUrl } = state.config;
  const jwt = parseJwt(token);
  if (!takesStudio(state) || !jwt || jwt.alg !== "EdDSA") return null;
  const key = studioKeys(state)?.keys[jwt.kid];
  if (!key || !verified(state, jwt, key)) return null;
  const { claims } = jwt;
  const now = state.now() / 1000;
  if (claims["iss"] !== studioUrl) return null;
  if (typeof claims["exp"] === "number" && claims["exp"] < now) return null;
  if (typeof claims["nbf"] === "number" && claims["nbf"] > now) return null;
  const audience = claims["aud"];
  if (typeof audience !== "string" || !intended(state, audience, host)) return null;
  if (typeof claims["sub"] !== "string") return null;
  return {
    type: "studio",
    workspaces: normalise(claims["workspaces"]),
    principal: { type: "user", externalId: claims["sub"] },
    expiresAt: typeof claims["exp"] === "number" ? claims["exp"] * 1000 : null,
  };
}

// Null for a request that isn't allowed in.
export function authenticate(
  state: State,
  token: string | null,
  host: string | undefined,
): Access | null {
  const { config } = state;
  if (!token) return config.requireAuth ? null : FULL_ACCESS;
  if (isJwt(token)) return studioAccess(state, token, host);
  if (token.startsWith("cflx_")) return serviceAccess(state, token);
  const [id, secret] = token.split(".");
  if (id && secret && token.split(".").length === 2) return sessionAccess(state, token);
  if (config.superTokenHash && sha256(token) === config.superTokenHash) {
    return { type: "super", workspaces: ["*"], principal: null };
  }
  return null;
}
