// HTTP for the launchers, over node:http rather than `fetch`: a Lambda
// invocation's response can be 15 minutes coming, longer than `fetch` will
// wait for headers, and a cluster's API can need a CA of its own.

import { readFileSync } from "node:fs";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import { type HttpClient, HttpError } from "@coflux/launchers";

// Errors that mean the request never reached the server.
const UNSENT = new Set([
  "ECONNREFUSED",
  "ENOTFOUND",
  "EAI_AGAIN",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "EADDRNOTAVAIL",
]);

const unsent = (error: NodeJS.ErrnoException) =>
  UNSENT.has(error.code ?? "") ||
  (error.code ?? "").startsWith("ERR_TLS_") ||
  /certificate|self.signed|unable to verify/i.test(error.message);

// A CA given as PEM, or as a path to read it from.
const readCa = (ca: string) => (ca.includes("-----BEGIN") ? ca : readFileSync(ca, "utf8"));

export const nodeHttp: HttpClient = (request) =>
  new Promise((resolve, reject) => {
    const url = new URL(request.url);
    const send = url.protocol === "https:" ? httpsRequest : httpRequest;
    const headers: Record<string, string | number> = { ...request.headers };
    if (request.body !== undefined) headers["content-length"] = Buffer.byteLength(request.body);
    let ca: string | undefined;
    try {
      ca = request.tls?.ca ? readCa(request.tls.ca) : undefined;
    } catch (error) {
      reject(new HttpError((error as Error).message, true));
      return;
    }
    const outgoing = send(
      url,
      {
        method: request.method,
        headers,
        ...(ca ? { ca } : {}),
        ...(request.tls?.insecure ? { rejectUnauthorized: false } : {}),
      },
      (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("error", (error) => reject(new HttpError(error.message, false)));
        response.on("end", () => {
          if (timer) clearTimeout(timer);
          const flat: { [name: string]: string } = {};
          for (const [name, value] of Object.entries(response.headers)) {
            if (value !== undefined) flat[name] = Array.isArray(value) ? value.join(", ") : value;
          }
          resolve({
            status: response.statusCode ?? 0,
            headers: flat,
            body: Buffer.concat(chunks).toString("utf8"),
          });
        });
      },
    );
    const timer =
      request.timeoutMs === undefined
        ? null
        : setTimeout(() => outgoing.destroy(new Error("request timed out")), request.timeoutMs);
    if (request.keepAlive) outgoing.on("socket", (socket) => socket.setKeepAlive(true, 30_000));
    outgoing.on("error", (error: NodeJS.ErrnoException) => {
      if (timer) clearTimeout(timer);
      reject(new HttpError(error.message, unsent(error)));
    });
    outgoing.end(request.body);
  });
