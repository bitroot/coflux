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
import type { EngineConfig, Session, State } from "./state.ts";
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

const projectKey = (config: EngineConfig) => hmacSha256(config.secret!, config.project ?? "");

const signature = (config: EngineConfig, random: string) =>
  toHex(hmacSha256(projectKey(config), random).slice(0, 4));

export const signToken = (state: State, random: string) => signature(state.config, random);

// The random part of a service token that's signed for this project, which is
// all that can be said of one without looking it up.
function signedService(config: EngineConfig, token: string): string | null {
  const match = SERVICE_TOKEN.exec(token);
  if (!match || !config.secret) return null;
  const [, random, given] = match as unknown as [string, string, string];
  return equalBytes(utf8(signature(config, random)), utf8(given)) ? random : null;
}

function serviceAccess(state: State, token: string): Access | null {
  const random = signedService(state.config, token);
  if (random === null) return null;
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

// A session's token is `<id>.<secret>`. Where the engine has a secret of its
// own, the secret is followed by a signature: the first 8 bytes of an HMAC over
// the two with a key for this project, as hex. So one that's made up can be
// told to be without the session being looked for, which is as far as a host
// can go (see `plausibleToken`). An engine with no secret has nothing to sign
// with, and its tokens are as they are.
const SESSION_SIGNATURE_LENGTH = 16;

const sessionSignature = (config: EngineConfig, externalId: string, secret: string) =>
  toHex(hmacSha256(projectKey(config), `session\0${externalId}.${secret}`).slice(0, 8));

export const sessionToken = (config: EngineConfig, externalId: string, secret: string) =>
  `${externalId}.${secret}${config.secret ? sessionSignature(config, externalId, secret) : ""}`;

// The session a token is for, and its secret, if it's signed as this engine's
// are. Whether there's such a session, with that secret, is still to be seen.
export function readSessionToken(
  config: EngineConfig,
  token: string | null,
): { externalId: string; secret: string } | null {
  const [externalId, rest, ...more] = (token ?? "").split(".");
  if (!externalId || !rest || more.length > 0) return null;
  if (!config.secret) return { externalId, secret: rest };
  const secret = rest.slice(0, -SESSION_SIGNATURE_LENGTH);
  const given = rest.slice(-SESSION_SIGNATURE_LENGTH);
  if (!secret) return null;
  const expected = sessionSignature(config, externalId, secret);
  return equalBytes(utf8(expected), utf8(given)) ? { externalId, secret } : null;
}

// The live session a token is for, if it's one's.
export function tokenSession(state: State, token: string | null): Session | null {
  const read = readSessionToken(state.config, token);
  const id = read && state.sessionIds.get(read.externalId);
  const session = id == null ? undefined : state.sessions.get(id);
  return session && sha256(read!.secret) === session.secretHash ? session : null;
}

function sessionAccess(state: State, token: string): Access | null {
  const session = tokenSession(state, token);
  if (!session) return null;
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
const takesStudio = (config: EngineConfig) => Boolean(config.studioTeams || config.studioHost);

export function studioKeysUrl(state: State, token: string | null): string | null {
  const { studioUrl } = state.config;
  if (!takesStudio(state.config) || !token || !isJwt(token)) return null;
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
  if (!signedBy(jwt, key)) return false;
  if (state.verifiedTokens.size >= VERIFIED_LIMIT) state.verifiedTokens.clear();
  state.verifiedTokens.add(cacheKey);
  return true;
}

function signedBy(jwt: Jwt, key: string): boolean {
  const publicKey = base64UrlBytes(key);
  return publicKey !== null && ed25519Verify(publicKey, utf8(jwt.signed), jwt.signature);
}

// Whether a token is for this engine: for its host, and either for a team it
// accepts (`<team>:<host>`), or for the host alone, if it takes those.
function intended(config: EngineConfig, audience: string, host: string | undefined): boolean {
  const { studioTeams, studioHost } = config;
  if (!host) return false;
  if (studioHost && audience === host) return true;
  const separator = audience.indexOf(":");
  if (separator <= 0 || audience.slice(separator + 1) !== host) return false;
  return (studioTeams ?? []).includes(audience.slice(0, separator));
}

// What a Studio token says, if it's one for this engine to take, and in date,
// whoever signed it. `now` is in milliseconds.
function studioClaims(
  config: EngineConfig,
  jwt: Jwt,
  host: string | undefined,
  now: number,
): Jwt["claims"] | null {
  if (!takesStudio(config) || jwt.alg !== "EdDSA") return null;
  const { claims } = jwt;
  if (claims["iss"] !== config.studioUrl) return null;
  if (typeof claims["exp"] === "number" && claims["exp"] < now / 1000) return null;
  if (typeof claims["nbf"] === "number" && claims["nbf"] > now / 1000) return null;
  const audience = claims["aud"];
  if (typeof audience !== "string" || !intended(config, audience, host)) return null;
  if (typeof claims["sub"] !== "string") return null;
  return claims;
}

function studioAccess(state: State, token: string, host: string | undefined): Access | null {
  const jwt = parseJwt(token);
  const claims = jwt && studioClaims(state.config, jwt, host, state.now());
  if (!jwt || !claims) return null;
  const key = studioKeys(state)?.keys[jwt.kid];
  if (!key || !verified(state, jwt, key)) return null;
  return {
    type: "studio",
    workspaces: normalise(claims["workspaces"]),
    principal: { type: "user", externalId: claims["sub"] as string },
    expiresAt: typeof claims["exp"] === "number" ? claims["exp"] * 1000 : null,
  };
}

// Which kind of token one is, going by its form alone, which is all that
// decides how it's judged.
function tokenKind(token: string): "studio" | "service" | "session" | "super" {
  if (isJwt(token)) return "studio";
  if (token.startsWith("cflx_")) return "service";
  const [id, secret] = token.split(".");
  if (id && secret && token.split(".").length === 2) return "session";
  return "super";
}

const isSuper = (config: EngineConfig, token: string) =>
  Boolean(config.superTokenHash) && sha256(token) === config.superTokenHash;

// Null for a request that isn't allowed in.
export function authenticate(
  state: State,
  token: string | null,
  host: string | undefined,
): Access | null {
  const { config } = state;
  if (!token) return config.requireAuth ? null : FULL_ACCESS;
  switch (tokenKind(token)) {
    case "studio":
      return studioAccess(state, token, host);
    case "service":
      return serviceAccess(state, token);
    case "session":
      return sessionAccess(state, token);
    case "super":
      return isSuper(config, token) ? { type: "super", workspaces: ["*"], principal: null } : null;
  }
}

// Screening, for a host that would rather not wake a project for a request it
// would only turn away: what can be told of a token from the engine's config
// alone, without anything the project holds. False only for one that
// `authenticate` wouldn't let in whatever that is, so a token that passes may
// still be refused (a service token that's been revoked, a session's that's
// made up), and the engine is still what decides. A Studio token is judged
// against the key it names, which is the host's to have fetched (see
// `studioKeyId`): null for one Studio doesn't have.
export function plausibleToken(
  config: EngineConfig,
  token: string | null,
  at: { host: string | undefined; now: number; studioKey: string | null },
): boolean {
  if (!token) return !config.requireAuth;
  switch (tokenKind(token)) {
    case "studio": {
      const jwt = parseJwt(token);
      if (!jwt || !studioClaims(config, jwt, at.host, at.now)) return false;
      return at.studioKey !== null && signedBy(jwt, at.studioKey);
    }
    case "service":
      return signedService(config, token) !== null;
    case "session":
      return readSessionToken(config, token) !== null;
    case "super":
      return isSuper(config, token);
  }
}

// The id of the key a Studio token says it's signed with, for a token that's
// Studio's kind.
export function studioKeyId(token: string): string | null {
  return tokenKind(token) === "studio" ? (parseJwt(token)?.kid ?? null) : null;
}
