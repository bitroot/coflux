// The blob endpoint, `/blobs/<key>`, over whatever stores the bytes. A key is
// the SHA-256 of the blob, in lowercase hex, and it's checked before anything
// touches the store, so a store only ever sees well-formed keys.
//
// `Body` is however the host carries bytes (a Node stream, a web stream...),
// since this package can't name either.

export interface BlobStore<Body> {
  // The blob's size, or null if there's no such blob.
  head(key: string): Promise<{ size: number } | null>;
  // The blob's bytes, or `length` of them from `offset`. Null if there's no
  // such blob.
  get(key: string, range?: { offset: number; length: number }): Promise<Body | null>;
  // Stores `body` under `key`, unless its SHA-256 isn't `key`, which is false.
  // A reader never sees a partly written blob.
  put(key: string, body: Body): Promise<boolean>;
}

export interface BlobReply<Body> {
  status: number;
  headers: { [name: string]: string };
  body?: Body | string;
}

const KEY = /^[0-9a-f]{64}$/;
const RANGE = /^bytes=(\d*)-(\d*)$/;

export const validKey = (key: string) => KEY.test(key);

export type Range =
  | { type: "none" }
  | { type: "range"; first: number; last: number }
  | { type: "unsatisfiable" };

// A single byte range. Anything unsupported (several ranges, other units,
// what can't be parsed, an inverted range) is as if no range was asked for.
export function parseRange(header: string | undefined, size: number): Range {
  if (header === undefined) return { type: "none" };
  const match = RANGE.exec(header);
  if (!match) return { type: "none" };
  const [, first = "", last = ""] = match;
  if (first === "" && last === "") return { type: "none" };
  if (first === "") {
    const count = Number(last);
    return count === 0 ? { type: "unsatisfiable" } : satisfiable(Math.max(size - count, 0), size - 1, size);
  }
  if (last === "") return satisfiable(Number(first), size - 1, size);
  if (Number(first) > Number(last)) return { type: "none" };
  return satisfiable(Number(first), Math.min(Number(last), size - 1), size);
}

function satisfiable(first: number, last: number, size: number): Range {
  return first >= size ? { type: "unsatisfiable" } : { type: "range", first, last };
}

const json = (status: number, error: string): BlobReply<never> => ({
  status,
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ error }),
});

export async function serveBlob<Body>(
  store: BlobStore<Body>,
  request: { method: string; key: string; range?: string | undefined; body: () => Body },
): Promise<BlobReply<Body>> {
  const { method, key } = request;
  if (method === "PUT") {
    if (!validKey(key)) return json(400, "invalid_key");
    return (await store.put(key, request.body()))
      ? { status: 204, headers: {} }
      : json(400, "hash_mismatch");
  }
  if (method !== "GET" && method !== "HEAD") return json(405, "method_not_allowed");
  const found = validKey(key) ? await store.head(key) : null;
  if (!found) return method === "GET" ? { status: 404, headers: {}, body: "Not found" } : { status: 404, headers: {} };
  const { size } = found;
  const headers = { "accept-ranges": "bytes", "content-length": String(size) };
  if (method === "HEAD") return { status: 200, headers };
  const range = parseRange(request.range, size);
  if (range.type === "unsatisfiable") {
    return { status: 416, headers: { "content-range": `bytes */${size}` }, body: "" };
  }
  const offset = range.type === "range" ? range.first : 0;
  const length = range.type === "range" ? range.last - range.first + 1 : size;
  const body = await store.get(key, range.type === "range" ? { offset, length } : undefined);
  if (body === null) return { status: 404, headers: {}, body: "Not found" };
  if (range.type === "none") return { status: 200, headers, body };
  return {
    status: 206,
    headers: {
      "accept-ranges": "bytes",
      "content-length": String(length),
      "content-range": `bytes ${range.first}-${range.last}/${size}`,
    },
    body,
  };
}
