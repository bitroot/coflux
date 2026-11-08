// The server's own AWS credentials, for a pool that names none, found the way
// the AWS SDKs look, in the same order: environment variables, a web identity
// token (a service account's, on EKS), the container credentials endpoint (an
// ECS task role), then instance metadata (an EC2 instance profile). A source
// that isn't configured is passed over; one that is and fails is an error.

import { readFile } from "node:fs/promises";
import { type Aws, AwsFailure, type Credentials, type HttpClient } from "@coflux/launchers";

const CONTAINER_HOST = "http://169.254.170.2";
const INSTANCE_METADATA = "http://169.254.169.254";
// These endpoints are on the link or not there at all: a slow answer means the
// latter.
const LOCAL_TIMEOUT_MS = 2_000;

const present = (value: string | undefined): value is string => value !== undefined && value !== "";

export function awsSurroundings(
  http: HttpClient,
  aws: () => Aws,
  env: NodeJS.ProcessEnv = process.env,
): (region: string) => Promise<Credentials | null> {
  const get = async (url: string, headers: { [name: string]: string } = {}, method = "GET") => {
    try {
      const response = await http({ method, url, headers, timeoutMs: LOCAL_TIMEOUT_MS });
      return response.status === 200 ? response.body : null;
    } catch {
      return null;
    }
  };

  const parse = (body: string | null): Credentials | null => {
    if (body === null) return null;
    try {
      const value = JSON.parse(body) as { [key: string]: unknown };
      const { AccessKeyId, SecretAccessKey, Token } = value;
      if (typeof AccessKeyId !== "string" || typeof SecretAccessKey !== "string") return null;
      return typeof Token === "string" && Token !== ""
        ? { accessKeyId: AccessKeyId, secretAccessKey: SecretAccessKey, sessionToken: Token }
        : { accessKeyId: AccessKeyId, secretAccessKey: SecretAccessKey };
    } catch {
      return null;
    }
  };

  const container = async () => {
    const url = present(env["AWS_CONTAINER_CREDENTIALS_FULL_URI"])
      ? env["AWS_CONTAINER_CREDENTIALS_FULL_URI"]
      : present(env["AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"])
        ? CONTAINER_HOST + env["AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"]
        : null;
    if (url === null) return null;
    let token = present(env["AWS_CONTAINER_AUTHORIZATION_TOKEN"])
      ? env["AWS_CONTAINER_AUTHORIZATION_TOKEN"]
      : null;
    if (token === null && present(env["AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"])) {
      token = await readFile(env["AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"], "utf8")
        .then((t) => t.trim())
        .catch(() => null);
    }
    return parse(await get(url, token ? { authorization: token } : {}));
  };

  const instance = async () => {
    if (["true", "1"].includes(env["AWS_EC2_METADATA_DISABLED"] ?? "")) return null;
    const base = env["AWS_EC2_METADATA_SERVICE_ENDPOINT"] || INSTANCE_METADATA;
    const token = await get(
      `${base}/latest/api/token`,
      { "x-aws-ec2-metadata-token-ttl-seconds": "21600" },
      "PUT",
    );
    if (token === null) return null;
    const headers = { "x-aws-ec2-metadata-token": token };
    const url = `${base}/latest/meta-data/iam/security-credentials/`;
    const role = (await get(url, headers))?.split("\n").map((r) => r.trim()).find(Boolean);
    return role ? parse(await get(url + role, headers)) : null;
  };

  return async (region) => {
    if (present(env["AWS_ACCESS_KEY_ID"]) && present(env["AWS_SECRET_ACCESS_KEY"])) {
      const token = env["AWS_SESSION_TOKEN"];
      return {
        accessKeyId: env["AWS_ACCESS_KEY_ID"],
        secretAccessKey: env["AWS_SECRET_ACCESS_KEY"],
        ...(present(token) ? { sessionToken: token } : {}),
      };
    }
    const tokenFile = env["AWS_WEB_IDENTITY_TOKEN_FILE"];
    const roleArn = env["AWS_ROLE_ARN"];
    if (present(tokenFile) && present(roleArn)) {
      // Read on every refresh, since whoever projects it there rotates it.
      return aws().assumeRoleWithWebIdentity(
        roleArn,
        () =>
          readFile(tokenFile, "utf8").catch((error: NodeJS.ErrnoException) => {
            throw new AwsFailure({
              kind: "assume_role",
              code: "token_unreadable",
              message: `${tokenFile}: ${error.code ?? error.message}`,
            });
          }),
        env["AWS_ROLE_SESSION_NAME"] || null,
        region || env["AWS_REGION"] || env["AWS_DEFAULT_REGION"] || null,
      );
    }
    return (await container()) ?? (await instance());
  };
}
