// What the AWS launchers share: credentials, signed requests, and reading an
// error back out of a response.
//
// Credentials come from the secret a pool names, or else from the engine's
// own surroundings, and then through the role the pool names, if it does.
// Assuming a role is a signed request to STS, so it's done here, for any
// host. The surroundings are the host's to search (environment variables, a
// web identity token file, the container or instance metadata endpoints),
// since they mean reading the host's environment and filesystem, or endpoints
// only reachable from the machine itself. A host that has none
// passes nothing, and a pool there has to name a secret, unless the host has
// an identity of another kind: tokens it signs itself, as an OpenID Connect
// issuer. A role that trusts the issuer is then assumed with a token alone.

import { type Credentials, sha256, sign } from "./sigv4.ts";
import { type HttpClient, HttpError, type HttpResponse, type Launcher } from "./types.ts";
import { parseJson } from "./util.ts";

export type { Credentials };

export interface AwsEnvironment {
  // The engine's own credentials, for a pool that names none, given the
  // pool's region. Null for none. Throws `AwsFailure` for credentials that
  // are configured but can't be had.
  surroundings?: (region: string) => Promise<Credentials | null>;
  // A token the host signs, saying that it's acting for `subject`, for
  // `audience` to check. For a pool that names a role and no credentials,
  // whose role is assumed with it, rather than with the surroundings.
  webIdentity?: (subject: string, audience: string) => Promise<string>;
  // Where STS is, overriding the regional endpoint.
  stsEndpoint?: string;
}

export type AwsError =
  // `identity` for a host that has one, which only a role can be assumed with.
  | { kind: "credentials_missing"; identity?: true }
  | { kind: "assume_role"; code: string; message: string | null }
  | { kind: "api"; status: number; type: string | null; message: string | null }
  | { kind: "request_failed"; message: string; unsent: boolean };

export class AwsFailure extends Error {
  constructor(readonly error: AwsError) {
    super(error.kind);
  }
}

export interface Connection {
  region: string;
  endpoint: string;
  credentials: Credentials;
}

// What every AWS API says when the credentials themselves are the problem.
const UNAUTHORIZED = new Set([
  "UnrecognizedClientException",
  "InvalidSignatureException",
  "SignatureDoesNotMatch",
  "ExpiredTokenException",
  "ExpiredToken",
  "InvalidClientTokenId",
  "InvalidAccessKeyId",
  "IncompleteSignature",
  "MissingAuthenticationToken",
]);

export const unauthorized = (type: string | null) => type !== null && UNAUTHORIZED.has(type);

const STS_VERSION = "2011-06-15";
const ROLE_SESSION_NAME = "coflux";
// Whom a token to assume a role with is for, which is what the identity
// provider made for the issuer has as its client ID.
const STS_AUDIENCE = "sts.amazonaws.com";
// STS credentials are replaced this long before they expire.
const REFRESH_MARGIN_MS = 300_000;
const STS_TIMEOUT_MS = 15_000;
const API_TIMEOUT_MS = 30_000;

// The type comes back as `ClusterNotFoundException`, or namespaced as
// `com.amazonaws.ecs#ClusterNotFoundException`, or with a suffix after a colon.
function cleanType(type: unknown): string | null {
  if (typeof type !== "string" || type === "") return null;
  return type.split("#").pop()!.split(":")[0]!;
}

const messageOf = (body: { [key: string]: unknown }) => {
  const message = body["message"] ?? body["Message"];
  return typeof message === "string" ? message : null;
};

function xmlText(body: string, element: string): string | null {
  const match = new RegExp(`<${element}>([^<]*)</${element}>`).exec(body);
  if (!match) return null;
  return match[1]!
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, "&");
}

export class Aws {
  // Credentials STS issued, until shortly before they expire: a poll runs every
  // few seconds per worker, and STS is neither local nor unthrottled.
  private readonly cache = new Map<string, Credentials>();

  constructor(
    readonly http: HttpClient,
    private readonly environment: AwsEnvironment = {},
  ) {}

  // A connection to one service, in the region the pool names.
  async connect(launcher: Launcher, defaultEndpoint: (region: string) => string): Promise<Connection> {
    const region = launcher["region"] as string;
    const credentials = await this.credentials(launcher, region);
    const endpoint = typeof launcher["endpoint"] === "string" ? launcher["endpoint"] : defaultEndpoint(region);
    return { region, endpoint, credentials };
  }

  private async credentials(launcher: Launcher, region: string): Promise<Credentials> {
    const configured = launcher.credentials ?? null;
    const roleArn = typeof launcher["roleArn"] === "string" ? launcher["roleArn"] : null;
    const { webIdentity } = this.environment;
    const base = async () => {
      if (configured) return configured;
      const found = await this.environment.surroundings?.(region);
      if (!found) {
        throw new AwsFailure({ kind: "credentials_missing", ...(webIdentity ? { identity: true } : {}) });
      }
      return found;
    };
    if (roleArn === null) return base();
    const externalId = typeof launcher["roleExternalId"] === "string" ? launcher["roleExternalId"] : null;
    const subject = launcher.subject;
    if (!configured && webIdentity && subject !== undefined) {
      // An external ID tells apart those who share the credentials a role is
      // assumed with. Here the token's subject does that, and STS takes no
      // external ID with a token, so one that's set would go unchecked.
      if (externalId !== null) {
        throw new AwsFailure({
          kind: "assume_role",
          code: "external_id_unsupported",
          message: "A role assumed with the engine's identity can't have an external ID",
        });
      }
      // By whom it's for as well, since the role may trust one pool and not
      // another.
      return this.withWebIdentity(`identity\0${roleArn}\0${subject}`, roleArn, null, region, () =>
        webIdentity(subject, STS_AUDIENCE).catch((error: unknown) => {
          throw new AwsFailure({
            kind: "assume_role",
            code: "token_unavailable",
            message: error instanceof Error ? error.message : String(error),
          });
        }),
      );
    }
    // Keyed by what the role is assumed with too: another identity may not be
    // allowed to, or be given less. The whole secret, not just its key ID, so
    // naming another pool's key ID doesn't get its credentials.
    const source = configured
      ? `static:${await sha256(
          [configured.accessKeyId, configured.secretAccessKey, configured.sessionToken ?? ""].join("\0"),
        )}`
      : "surroundings";
    return this.cached(`role\0${roleArn}\0${externalId ?? ""}\0${source}`, async () => {
      const params: [string, string][] = [
        ["Action", "AssumeRole"],
        ["RoleArn", roleArn],
        ["RoleSessionName", ROLE_SESSION_NAME],
      ];
      if (externalId !== null) params.push(["ExternalId", externalId]);
      return this.sts(params, await base(), region);
    });
  }

  // For a host whose surroundings include a web identity token (a service
  // account's, on EKS): the token is its own authentication.
  async assumeRoleWithWebIdentity(
    roleArn: string,
    token: () => Promise<string>,
    sessionName: string | null,
    region: string | null,
  ): Promise<Credentials> {
    return this.withWebIdentity(`web\0${roleArn}`, roleArn, sessionName, region, token);
  }

  private async withWebIdentity(
    key: string,
    roleArn: string,
    sessionName: string | null,
    region: string | null,
    token: () => Promise<string>,
  ): Promise<Credentials> {
    return this.cached(key, async () =>
      this.sts(
        [
          ["Action", "AssumeRoleWithWebIdentity"],
          ["RoleArn", roleArn],
          ["RoleSessionName", sessionName ?? ROLE_SESSION_NAME],
          ["WebIdentityToken", (await token()).trim()],
        ],
        null,
        region,
      ),
    );
  }

  private async cached(key: string, fetchCredentials: () => Promise<Credentials>) {
    const found = this.cache.get(key);
    if (found && (found.expiresAt ?? 0) - Date.now() > REFRESH_MARGIN_MS) return found;
    const credentials = await fetchCredentials();
    this.cache.set(key, credentials);
    return credentials;
  }

  // The Query protocol: form parameters in a POST, and XML back.
  private async sts(
    params: [string, string][],
    credentials: Credentials | null,
    region: string | null,
  ): Promise<Credentials> {
    const url =
      this.environment.stsEndpoint ??
      (region ? `https://sts.${region}.amazonaws.com/` : "https://sts.amazonaws.com/");
    const body = [["Version", STS_VERSION], ...params]
      .map(([k, v]) => `${encodeURIComponent(k!)}=${encodeURIComponent(v!)}`)
      .join("&");
    let headers: { [name: string]: string } = {
      "content-type": "application/x-www-form-urlencoded",
    };
    if (credentials) {
      const signed = await sign(
        { method: "POST", url, headers, body },
        credentials,
        region ?? "us-east-1",
        "sts",
      );
      headers = { ...headers, ...signed };
    }
    let response: HttpResponse;
    try {
      response = await this.http({ method: "POST", url, headers, body, timeoutMs: STS_TIMEOUT_MS });
    } catch {
      throw new AwsFailure({ kind: "assume_role", code: "request_failed", message: null });
    }
    if (response.status !== 200) {
      throw new AwsFailure({
        kind: "assume_role",
        code: xmlText(response.body, "Code") ?? `status_${response.status}`,
        message: xmlText(response.body, "Message"),
      });
    }
    const accessKeyId = xmlText(response.body, "AccessKeyId");
    const secretAccessKey = xmlText(response.body, "SecretAccessKey");
    const sessionToken = xmlText(response.body, "SessionToken");
    const expiration = Date.parse(xmlText(response.body, "Expiration") ?? "");
    if (!accessKeyId || !secretAccessKey || !sessionToken || Number.isNaN(expiration)) {
      throw new AwsFailure({ kind: "assume_role", code: "unexpected_response", message: null });
    }
    return { accessKeyId, secretAccessKey, sessionToken, expiresAt: expiration };
  }

  // A JSON 1.1 call: a POST, with the operation in a header.
  async json(
    connection: Connection,
    service: string,
    region: string,
    endpoint: string,
    target: string,
    body: unknown,
  ): Promise<{ [key: string]: unknown }> {
    const payload = JSON.stringify(body);
    const headers = {
      "content-type": "application/x-amz-json-1.1",
      "x-amz-target": target,
    };
    const signed = await sign(
      { method: "POST", url: endpoint, headers, body: payload },
      connection.credentials,
      region,
      service,
    );
    const response = await this.send({
      method: "POST",
      url: endpoint,
      headers: { ...headers, ...signed },
      body: payload,
      timeoutMs: API_TIMEOUT_MS,
    });
    const decoded = parseJson(response.body);
    if (response.status >= 200 && response.status < 300) return decoded;
    throw new AwsFailure({
      kind: "api",
      status: response.status,
      type: cleanType(decoded["__type"]),
      message: messageOf(decoded),
    });
  }

  // A REST-JSON call. The whole response for a success, since a REST API says
  // as much in its headers as in its body.
  async rest(
    connection: Connection,
    service: string,
    method: string,
    path: string,
    options: {
      query?: [string, string][];
      headers?: { [name: string]: string };
      body?: string;
      timeoutMs?: number;
      keepAlive?: boolean;
    } = {},
  ): Promise<HttpResponse> {
    const query = (options.query ?? [])
      .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
      .join("&");
    const url = `${connection.endpoint}${path}${query ? `?${query}` : ""}`;
    const body = options.body ?? "";
    const headers = options.headers ?? {};
    const signed = await sign({ method, url, headers, body }, connection.credentials, connection.region, service);
    const response = await this.send({
      method,
      url,
      headers: { ...headers, ...signed },
      ...(method === "GET" ? {} : { body }),
      timeoutMs: options.timeoutMs ?? API_TIMEOUT_MS,
      ...(options.keepAlive ? { keepAlive: true } : {}),
    });
    if (response.status >= 200 && response.status < 300) return response;
    const decoded = parseJson(response.body);
    throw new AwsFailure({
      kind: "api",
      status: response.status,
      type: cleanType(response.headers["x-amzn-errortype"]) ?? cleanType(decoded["__type"]),
      message: messageOf(decoded),
    });
  }

  private async send(request: Parameters<HttpClient>[0]): Promise<HttpResponse> {
    try {
      return await this.http(request);
    } catch (error) {
      throw new AwsFailure({
        kind: "request_failed",
        message: error instanceof Error ? error.message : String(error),
        unsent: error instanceof HttpError && error.unsent,
      });
    }
  }
}

// An error as something to tell apart, or to show.
export function failureOf(error: unknown): AwsError {
  if (error instanceof AwsFailure) return error.error;
  return { kind: "request_failed", message: error instanceof Error ? error.message : String(error), unsent: false };
}

// For a poll or a stop, where the error is retried rather than shown.
export function describe(error: AwsError): string {
  switch (error.kind) {
    case "credentials_missing":
      return "credentials_missing";
    case "assume_role":
      return `assume_role_failed:${error.code}`;
    case "request_failed":
      return "request_failed";
    case "api":
      return error.type ? `api_error:${error.type}` : `api_status:${error.status}`;
  }
}

// What's common to launch failures: a code, and the API's own message, which
// for an invalid request is the only thing that says what was wrong.
export function commonLaunchError(error: AwsError): { error: string; detail: string | null } | null {
  switch (error.kind) {
    case "credentials_missing":
      return {
        error: "launch_credentials_missing",
        detail: error.identity
          ? "The pool names no credentialsSecrets, and no roleArn to assume with the engine's identity"
          : "The pool names no credentialsSecrets, and the engine has no credentials of its own",
      };
    case "assume_role":
      return {
        error: "launch_assume_role_failed",
        detail: error.message ? `${error.code}: ${error.message}` : error.code,
      };
    case "request_failed":
      return { error: "launch_request_failed", detail: error.unsent ? error.message : null };
    default:
      return null;
  }
}
