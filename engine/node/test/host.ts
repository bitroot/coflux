// The Node host, started on a port of its own with a data directory of its own,
// and requests to it as a client sends them. For what only the host does:
// routing, sockets, settings and what it stores outside the engine.

import { createHash } from "node:crypto";
import { mkdtempSync } from "node:fs";
import { type IncomingHttpHeaders, request } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { EngineConfig } from "@coflux/core";
import { type ServerConfig, start } from "../src/server.ts";

export const TOKEN = "super-secret";

// A host for projects at `<project>.localhost`, requiring the super token,
// with the engine and the rest of its configuration as given beside that.
export async function server(
  engine: Partial<EngineConfig> = {},
  rest: Partial<Omit<ServerConfig, "engine" | "port" | "dataDir">> = {},
) {
  const dataDir = mkdtempSync(join(tmpdir(), "coflux-engine-"));
  const { server, stop } = await start({
    port: 0,
    dataDir,
    routing: { project: null, publicHost: "%.localhost" },
    engine: {
      version: "0.1.0",
      apiVersion: "0.1",
      requireAuth: true,
      superTokenHash: createHash("sha256").update(TOKEN).digest("hex"),
      secret: "a-secret",
      ...engine,
    },
    telemetry: { retentionMs: null },
    allowOrigins: [],
    cliPath: "coflux",
    ...rest,
  });
  const { port } = server.address() as AddressInfo;
  return { port, dataDir, stop };
}

// A request, and the response's status, headers and body, as text and as it
// came.
export function send(
  port: number,
  path: string,
  options: { headers?: Record<string, string>; method?: string; body?: Buffer | Buffer[] } = {},
): Promise<{ status: number; headers: IncomingHttpHeaders; body: string; bytes: Buffer }> {
  return new Promise((resolve, reject) => {
    const outgoing = request(
      { host: "127.0.0.1", port, path, method: options.method ?? "GET", headers: options.headers, agent: false },
      (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", () => {
          const bytes = Buffer.concat(chunks);
          resolve({ status: response.statusCode!, headers: response.headers, body: bytes.toString(), bytes });
        });
      },
    );
    // A server that answers before reading everything may close mid-upload.
    outgoing.on("error", (error: NodeJS.ErrnoException) => {
      if (error.code !== "EPIPE" && error.code !== "ECONNRESET") reject(error);
    });
    const parts = options.body === undefined ? [] : Array.isArray(options.body) ? options.body : [options.body];
    for (const part of parts) outgoing.write(part);
    outgoing.end();
  });
}
