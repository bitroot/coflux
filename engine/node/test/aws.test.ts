// AWS credentials: from a pool, from the engine's surroundings, and through a
// role the pool names.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import {
  Aws,
  AwsFailure,
  type AwsEnvironment,
  type HttpClient,
  type HttpRequest,
  type Launcher,
} from "@coflux/launchers";
import { awsSurroundings } from "../src/launchers/aws.ts";

const STATIC = { accessKeyId: "AKIASTATIC", secretAccessKey: "static-secret" };
const ROLE_ARN = "arn:aws:iam::123456789012:role/coflux-launcher";

// An HTTP client that answers every request the same way, keeping what it was
// asked.
function stub(status: number, body: string | (() => never)) {
  const requests: HttpRequest[] = [];
  const http: HttpClient = async (request) => {
    requests.push(request);
    if (typeof body === "function") body();
    return { status, headers: {}, body: body as string };
  };
  return { http, requests };
}

const refuse: HttpClient = async () => assert.fail("no request was expected");

const credentialsXml = (inSeconds: number) =>
  `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult>` +
  `<Credentials><AccessKeyId>ASIAASSUMED</AccessKeyId><SecretAccessKey>assumed-secret</SecretAccessKey>` +
  `<SessionToken>assumed-token</SessionToken>` +
  `<Expiration>${new Date(Date.now() + inSeconds * 1000).toISOString()}</Expiration></Credentials>` +
  `</AssumeRoleResult></AssumeRoleResponse>`;

const params = (request: HttpRequest) => Object.fromEntries(new URLSearchParams(request.body));

const pool = (fields: { [key: string]: unknown } = {}): Launcher =>
  ({ type: "ecs", region: "eu-west-1", credentials: STATIC, ...fields }) as Launcher;

const credentialsOf = async (aws: Aws, launcher: Launcher) =>
  (await aws.connect(launcher, () => "https://ecs.example.com")).credentials;

async function failureOf(promise: Promise<unknown>) {
  try {
    await promise;
  } catch (error) {
    if (error instanceof AwsFailure) return error.error;
    throw error;
  }
  assert.fail("expected a failure");
}

test("static credentials are used as they are when there's no role to assume", async () => {
  assert.deepEqual(await credentialsOf(new Aws(refuse), pool()), STATIC);
});

test("a role is assumed through STS, signed with the credentials found, and what it issues used", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const credentials = await credentialsOf(
    new Aws(http),
    pool({
      credentials: { ...STATIC, sessionToken: "static-token" },
      roleArn: ROLE_ARN,
      roleExternalId: "team-42",
    }),
  );
  assert.equal(credentials.accessKeyId, "ASIAASSUMED");
  assert.equal(credentials.secretAccessKey, "assumed-secret");
  assert.equal(credentials.sessionToken, "assumed-token");
  const [request] = requests;
  assert.equal(request!.url, "https://sts.eu-west-1.amazonaws.com/");
  assert.deepEqual(params(request!), {
    Version: "2011-06-15",
    Action: "AssumeRole",
    RoleArn: ROLE_ARN,
    RoleSessionName: "coflux",
    ExternalId: "team-42",
  });
  const authorization = request!.headers!["authorization"]!;
  assert.match(authorization, /^AWS4-HMAC-SHA256 Credential=AKIASTATIC\//);
  assert.match(authorization, /\/eu-west-1\/sts\/aws4_request/);
  assert.equal(request!.headers!["x-amz-security-token"], "static-token");
});

test("a role is assumed without an external ID when the pool names none", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  await credentialsOf(new Aws(http), pool({ roleArn: ROLE_ARN }));
  assert.equal("ExternalId" in params(requests[0]!), false);
});

test("STS refusing a role is reported with its own code and message", async () => {
  const body =
    `<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code>` +
    `<Message>User &quot;AKIASTATIC&quot; is not authorized to perform: sts:AssumeRole</Message>` +
    `</Error></ErrorResponse>`;
  const { http } = stub(403, body);
  assert.deepEqual(await failureOf(credentialsOf(new Aws(http), pool({ roleArn: ROLE_ARN }))), {
    kind: "assume_role",
    code: "AccessDenied",
    message: 'User "AKIASTATIC" is not authorized to perform: sts:AssumeRole',
  });
});

test("STS being unreachable, or answering with something else, is reported", async () => {
  const cases: [ReturnType<typeof stub>, string][] = [
    [stub(0, () => assert.fail("refused")), "request_failed"],
    [stub(200, "<html>not sts</html>"), "unexpected_response"],
    [stub(503, ""), "status_503"],
  ];
  for (const [{ http }, code] of cases) {
    assert.deepEqual(await failureOf(credentialsOf(new Aws(http), pool({ roleArn: ROLE_ARN }))), {
      kind: "assume_role",
      code,
      message: null,
    });
  }
});

test("a role needs credentials to assume it with", async () => {
  const aws = new Aws(refuse, { surroundings: async () => null });
  assert.deepEqual(await failureOf(credentialsOf(aws, pool({ credentials: undefined, roleArn: ROLE_ARN }))), {
    kind: "credentials_missing",
  });
});

test("credentials from STS are replaced when they're about to expire", async () => {
  const { http, requests } = stub(200, credentialsXml(60));
  const aws = new Aws(http);
  await credentialsOf(aws, pool({ roleArn: ROLE_ARN }));
  await credentialsOf(aws, pool({ roleArn: ROLE_ARN }));
  assert.equal(requests.length, 2);
});

test("the role, its external ID and what it's assumed with each key a cached entry", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const aws = new Aws(http);
  const role = pool({ roleArn: ROLE_ARN });
  const withExternalId = pool({ roleArn: ROLE_ARN, roleExternalId: "x" });
  await credentialsOf(aws, role);
  await credentialsOf(aws, withExternalId);
  await credentialsOf(aws, pool({ roleArn: "arn:aws:iam::123456789012:role/another" }));
  await credentialsOf(aws, pool({ roleArn: ROLE_ARN, credentials: { ...STATIC, accessKeyId: "AKIAOTHER" } }));
  assert.equal(requests.length, 4);
  await credentialsOf(aws, role);
  await credentialsOf(aws, withExternalId);
  assert.equal(requests.length, 4);
});

test("a refusal from STS isn't cached", async () => {
  let status = 500;
  const http: HttpClient = async () => ({ status, headers: {}, body: status === 200 ? credentialsXml(3600) : "" });
  const aws = new Aws(http);
  assert.deepEqual(await failureOf(credentialsOf(aws, pool({ roleArn: ROLE_ARN }))), {
    kind: "assume_role",
    code: "status_500",
    message: null,
  });
  status = 200;
  assert.equal((await credentialsOf(aws, pool({ roleArn: ROLE_ARN }))).accessKeyId, "ASIAASSUMED");
});

// An engine whose surroundings are a web identity token, as on EKS.
function webIdentity(http: HttpClient, env: { [name: string]: string } = {}) {
  const dir = mkdtempSync(join(tmpdir(), "coflux-aws-"));
  const tokenFile = join(dir, "token");
  writeFileSync(tokenFile, "eyJ.web.identity\n");
  let aws: Aws;
  const environment: AwsEnvironment = {
    surroundings: awsSurroundings(http, () => aws, {
      AWS_WEB_IDENTITY_TOKEN_FILE: tokenFile,
      AWS_ROLE_ARN: ROLE_ARN,
      AWS_EC2_METADATA_DISABLED: "true",
      ...env,
    }),
  };
  aws = new Aws(http, environment);
  return { aws, tokenFile };
}

const fromSurroundings = (fields: { [key: string]: unknown } = {}) => pool({ credentials: undefined, ...fields });

test("a web identity in the surroundings is exchanged with STS, unsigned", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const { aws } = webIdentity(http);
  const credentials = await credentialsOf(aws, fromSurroundings());
  assert.equal(credentials.accessKeyId, "ASIAASSUMED");
  assert.equal(credentials.sessionToken, "assumed-token");
  assert.deepEqual(params(requests[0]!), {
    Version: "2011-06-15",
    Action: "AssumeRoleWithWebIdentity",
    RoleArn: ROLE_ARN,
    RoleSessionName: "coflux",
    WebIdentityToken: "eyJ.web.identity",
  });
  assert.equal(requests[0]!.headers!["authorization"], undefined);
});

test("a web identity is named by AWS_ROLE_SESSION_NAME, and uses the engine's own region without the pool's", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const { aws } = webIdentity(http, { AWS_ROLE_SESSION_NAME: "coflux-engine", AWS_REGION: "us-east-2" });
  await credentialsOf(aws, fromSurroundings({ region: "" }));
  assert.equal(requests[0]!.url, "https://sts.us-east-2.amazonaws.com/");
  assert.equal(params(requests[0]!)["RoleSessionName"], "coflux-engine");
});

test("a web identity is then what a pool's role is assumed with", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const { aws } = webIdentity(http);
  await credentialsOf(aws, fromSurroundings({ roleArn: "arn:aws:iam::210987654321:role/other-account" }));
  const [first, second] = requests;
  assert.equal(params(first!)["Action"], "AssumeRoleWithWebIdentity");
  assert.equal(params(second!)["Action"], "AssumeRole");
  assert.equal(params(second!)["RoleArn"], "arn:aws:iam::210987654321:role/other-account");
  assert.match(second!.headers!["authorization"]!, /Credential=ASIAASSUMED\//);
});

test("a web identity token that can't be read is an error rather than something to look past", async () => {
  const { aws, tokenFile } = webIdentity(refuse);
  rmSync(tokenFile);
  const failure = await failureOf(credentialsOf(aws, fromSurroundings()));
  assert.equal(failure.kind, "assume_role");
  assert.equal(failure.kind === "assume_role" && failure.code, "token_unreadable");
  assert.ok(failure.kind === "assume_role" && failure.message?.includes(tokenFile));
});

test("a web identity gives way to static credentials on the pool", async () => {
  const { aws } = webIdentity(refuse);
  assert.deepEqual(await credentialsOf(aws, pool()), STATIC);
});

test("a web identity's credentials are cached too", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const { aws } = webIdentity(http);
  const first = await credentialsOf(aws, fromSurroundings());
  assert.deepEqual(await credentialsOf(aws, fromSurroundings()), first);
  assert.equal(requests.length, 1);
});

// A host that signs tokens of its own, and has nothing else: what it signs is
// kept, as whom it was asked to sign for.
function issuer(http: HttpClient) {
  const asked: [string, string][] = [];
  const aws = new Aws(http, {
    webIdentity: async (subject, audience) => {
      asked.push([subject, audience]);
      return `token-for-${subject}`;
    },
  });
  return { aws, asked };
}

const SUBJECT = "workspace:production:pool:batch";

const forSubject = (fields: { [key: string]: unknown } = {}) =>
  pool({ credentials: undefined, subject: SUBJECT, roleArn: ROLE_ARN, ...fields });

test("a host's own identity is what a pool's role is assumed with, as a token for the pool, unsigned", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const { aws, asked } = issuer(http);
  const credentials = await credentialsOf(aws, forSubject());
  assert.equal(credentials.accessKeyId, "ASIAASSUMED");
  assert.deepEqual(asked, [[SUBJECT, "sts.amazonaws.com"]]);
  assert.equal(requests[0]!.url, "https://sts.eu-west-1.amazonaws.com/");
  assert.deepEqual(params(requests[0]!), {
    Version: "2011-06-15",
    Action: "AssumeRoleWithWebIdentity",
    RoleArn: ROLE_ARN,
    RoleSessionName: "coflux",
    WebIdentityToken: `token-for-${SUBJECT}`,
  });
  assert.equal(requests[0]!.headers!["authorization"], undefined);
});

test("a host's own identity gives way to static credentials on the pool", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const { aws, asked } = issuer(http);
  await credentialsOf(aws, forSubject({ credentials: STATIC }));
  assert.deepEqual(asked, []);
  assert.equal(params(requests[0]!)["Action"], "AssumeRole");
});

test("a host's own identity is nothing to launch with unless there's a role to assume with it", async () => {
  const { aws } = issuer(refuse);
  assert.deepEqual(await failureOf(credentialsOf(aws, forSubject({ roleArn: undefined }))), {
    kind: "credentials_missing",
    identity: true,
  });
});

test("an external ID is refused with a host's own identity, rather than going unchecked", async () => {
  const { aws, asked } = issuer(refuse);
  const failure = await failureOf(credentialsOf(aws, forSubject({ roleExternalId: "team-42" })));
  assert.equal(failure.kind === "assume_role" && failure.code, "external_id_unsupported");
  assert.deepEqual(asked, []);
});

test("credentials a role gave one pool aren't another's, for the same role", async () => {
  const { http, requests } = stub(200, credentialsXml(3600));
  const { aws, asked } = issuer(http);
  await credentialsOf(aws, forSubject());
  await credentialsOf(aws, forSubject());
  assert.equal(requests.length, 1);
  await credentialsOf(aws, forSubject({ subject: "workspace:staging:pool:batch" }));
  assert.equal(requests.length, 2);
  assert.deepEqual(
    asked.map(([subject]) => subject),
    [SUBJECT, "workspace:staging:pool:batch"],
  );
});

test("a token that can't be signed is reported as the role not having been assumed", async () => {
  const aws = new Aws(refuse, {
    webIdentity: async () => {
      throw new Error("no signing key");
    },
  });
  assert.deepEqual(await failureOf(credentialsOf(aws, forSubject())), {
    kind: "assume_role",
    code: "token_unavailable",
    message: "no signing key",
  });
});

// Surroundings with nothing for the instance metadata endpoint to find, unless
// a test says otherwise.
function surroundings(http: HttpClient, env: { [name: string]: string }) {
  return awsSurroundings(http, () => new Aws(http), { AWS_EC2_METADATA_DISABLED: "true", ...env });
}

test("the engine's own credentials are its environment's first, then an ECS task role's, then an instance profile's", async () => {
  const fromEnv = surroundings(refuse, {
    AWS_ACCESS_KEY_ID: "AKIAENV",
    AWS_SECRET_ACCESS_KEY: "env-secret",
    AWS_SESSION_TOKEN: "env-token",
    AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: "/v2/credentials/x",
  });
  assert.deepEqual(await fromEnv("eu-west-1"), {
    accessKeyId: "AKIAENV",
    secretAccessKey: "env-secret",
    sessionToken: "env-token",
  });

  const role = JSON.stringify({ AccessKeyId: "ASIATASK", SecretAccessKey: "task-secret", Token: "task-token" });
  const task = stub(200, role);
  assert.deepEqual(await surroundings(task.http, { AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: "/v2/credentials/x" })("eu-west-1"), {
    accessKeyId: "ASIATASK",
    secretAccessKey: "task-secret",
    sessionToken: "task-token",
  });
  assert.equal(task.requests[0]!.url, "http://169.254.170.2/v2/credentials/x");

  const dir = mkdtempSync(join(tmpdir(), "coflux-aws-"));
  writeFileSync(join(dir, "token"), "pod-token\n");
  const pod = stub(200, role);
  await surroundings(pod.http, {
    AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://169.254.170.23/v1/credentials",
    AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: join(dir, "token"),
  })("eu-west-1");
  assert.equal(pod.requests[0]!.url, "http://169.254.170.23/v1/credentials");
  assert.equal(pod.requests[0]!.headers!["authorization"], "pod-token");

  // Instance metadata asks for a session token, then the role, then its
  // credentials.
  const asked: HttpRequest[] = [];
  const instance: HttpClient = async (request) => {
    asked.push(request);
    if (request.method === "PUT") return { status: 200, headers: {}, body: "imds-token" };
    if (request.url.endsWith("/security-credentials/")) return { status: 200, headers: {}, body: "worker-role\n" };
    return { status: 200, headers: {}, body: JSON.stringify({ AccessKeyId: "ASIAEC2", SecretAccessKey: "ec2-secret" }) };
  };
  const found = await awsSurroundings(instance, () => new Aws(instance), {})("eu-west-1");
  assert.deepEqual(found, { accessKeyId: "ASIAEC2", secretAccessKey: "ec2-secret" });
  assert.deepEqual(
    asked.map((r) => [r.method, r.url, r.headers!["x-aws-ec2-metadata-token"] ?? null]),
    [
      ["PUT", "http://169.254.169.254/latest/api/token", null],
      ["GET", "http://169.254.169.254/latest/meta-data/iam/security-credentials/", "imds-token"],
      ["GET", "http://169.254.169.254/latest/meta-data/iam/security-credentials/worker-role", "imds-token"],
    ],
  );
});

test("surroundings with no credentials in them, or none that can be read, have none", async () => {
  assert.equal(await surroundings(refuse, {})("eu-west-1"), null);
  const unreachable: HttpClient = async () => {
    throw new Error("connect EHOSTUNREACH");
  };
  assert.equal(await awsSurroundings(unreachable, () => new Aws(unreachable), {})("eu-west-1"), null);
  const garbled = stub(200, "not json");
  assert.equal(await surroundings(garbled.http, { AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: "/x" })("eu-west-1"), null);
  const refused = stub(403, "{}");
  assert.equal(await surroundings(refused.http, { AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: "/x" })("eu-west-1"), null);
});
