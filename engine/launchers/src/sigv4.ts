// AWS Signature Version 4, with crypto.subtle.

export interface Credentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  // Milliseconds, for credentials that STS issued.
  expiresAt?: number;
}

const encoder = new TextEncoder();

const hex = (buffer: ArrayBuffer) =>
  Array.from(new Uint8Array(buffer), (b) => b.toString(16).padStart(2, "0")).join("");

export const sha256 = async (text: string) =>
  hex(await crypto.subtle.digest("SHA-256", encoder.encode(text)));

async function hmac(key: Uint8Array<ArrayBuffer>, text: string): Promise<Uint8Array<ArrayBuffer>> {
  const imported = await crypto.subtle.importKey(
    "raw",
    key,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return new Uint8Array(await crypto.subtle.sign("HMAC", imported, encoder.encode(text)));
}

// RFC 3986: everything but the unreserved characters.
const encode = (text: string) =>
  encodeURIComponent(text).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);

// `20240102T030405Z`.
const amzDate = (now: Date) => now.toISOString().replace(/[-:]/g, "").replace(/\.\d+/, "");

// The headers to add to a request to sign it: `authorization`, `x-amz-date`,
// and the session token if there is one. Everything in `headers` is signed,
// along with the host, which is the URL's, as an HTTP client will send it.
//
// The path is signed as AWS services other than S3 expect: each segment of it
// as it's sent, encoded again. A character left unencoded in the URL (a colon
// in a Lambda ARN, say) is so signed as its encoding, which is what AWS makes
// of it too.
export async function sign(
  request: { method: string; url: string; headers: { [name: string]: string }; body: string },
  credentials: Credentials,
  region: string,
  service: string,
  now = new Date(),
): Promise<{ [name: string]: string }> {
  const url = new URL(request.url);
  const timestamp = amzDate(now);
  const date = timestamp.slice(0, 8);
  const added: { [name: string]: string } = { "x-amz-date": timestamp };
  if (credentials.sessionToken) added["x-amz-security-token"] = credentials.sessionToken;

  const headers: { [name: string]: string } = { host: url.host };
  for (const [name, value] of Object.entries({ ...request.headers, ...added })) {
    headers[name.toLowerCase()] = value.trim().replace(/\s+/g, " ");
  }
  const names = Object.keys(headers).sort();
  const signedHeaders = names.join(";");

  const query: [string, string][] = [];
  url.searchParams.forEach((value, key) => query.push([encode(key), encode(value)]));
  query.sort(([a, x], [b, y]) => (a < b ? -1 : a > b ? 1 : x < y ? -1 : x > y ? 1 : 0));

  const canonical = [
    request.method.toUpperCase(),
    url.pathname.split("/").map(encode).join("/") || "/",
    query.map(([k, v]) => `${k}=${v}`).join("&"),
    names.map((name) => `${name}:${headers[name]}\n`).join(""),
    signedHeaders,
    await sha256(request.body),
  ].join("\n");

  const scope = `${date}/${region}/${service}/aws4_request`;
  const toSign = ["AWS4-HMAC-SHA256", timestamp, scope, await sha256(canonical)].join("\n");
  // Copied, as some runtimes' types don't promise `encode` an `ArrayBuffer`.
  let key = await hmac(new Uint8Array(encoder.encode(`AWS4${credentials.secretAccessKey}`)), date);
  key = await hmac(key, region);
  key = await hmac(key, service);
  key = await hmac(key, "aws4_request");
  const signature = Array.from(await hmac(key, toSign), (b) => b.toString(16).padStart(2, "0")).join(
    "",
  );
  return {
    ...added,
    authorization:
      `AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/${scope}, ` +
      `SignedHeaders=${signedHeaders}, Signature=${signature}`,
  };
}
