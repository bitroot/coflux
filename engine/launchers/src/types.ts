// What a launcher is, and the HTTP it's given to make its requests with.

import type {
  CheckRequest,
  CheckResult,
  LaunchData,
  LaunchResult,
  Launcher,
  PollResult,
  StopResult,
} from "@coflux/core";

export type { CheckRequest, CheckResult, LaunchData, LaunchResult, Launcher, PollResult, StopResult };

export interface LaunchRequest {
  // The worker's external id, and the pool it's for.
  worker: string;
  pool: string;
  launcher: Launcher;
  env: { [name: string]: string };
  args: string[];
  // For a launcher that learns by itself that a worker has exited, once the
  // launch has been answered, so that it needn't wait to be polled.
  onExit?: () => void;
}

// One kind of launcher. Each call settles with a result rather than throwing,
// though a host should still treat a throw as a failure. A check asks only
// what can be asked without starting anything.
export interface WorkerLauncher {
  launch(request: LaunchRequest): Promise<LaunchResult>;
  check(request: CheckRequest): Promise<CheckResult>;
  poll(data: LaunchData, launcher: Launcher): Promise<PollResult>;
  stop(data: LaunchData, launcher: Launcher): Promise<StopResult>;
}

export interface HttpRequest {
  method: string;
  url: string;
  headers?: { [name: string]: string };
  body?: string;
  // How long to wait for the whole response. Unset, the client's default.
  timeoutMs?: number;
  // Hold the connection open with TCP keepalives, for a response that may be
  // a long time coming.
  keepAlive?: boolean;
  // Trust for a server whose certificate isn't publicly rooted: a CA, as PEM
  // or as a path the host can read, or none at all. Only some hosts can.
  tls?: { ca?: string; insecure?: boolean };
}

export interface HttpResponse {
  status: number;
  // Lower-case names.
  headers: { [name: string]: string };
  body: string;
}

// A request that got no response throws this. `unsent` says the request is
// known not to have reached the server (no route, refused, a TLS failure), so
// that nothing it asked for can have happened.
export class HttpError extends Error {
  constructor(
    message: string,
    readonly unsent: boolean,
  ) {
    super(message);
  }
}

// A request that asks for trust (`tls`) the client can't give. Refused rather
// than sent without it, so the setting isn't silently ignored.
export class TlsUnsupported extends HttpError {
  constructor() {
    super("a custom CA, or skipping TLS verification, isn't supported here", true);
  }
}

export type HttpClient = (request: HttpRequest) => Promise<HttpResponse>;

// HTTP through `fetch`, for hosts with nothing else. It can't be told whom to trust, or
// when a request wasn't sent.
export const fetchClient: HttpClient = async (request) => {
  if (request.tls?.ca || request.tls?.insecure) throw new TlsUnsupported();
  let response: Response;
  try {
    response = await fetch(request.url, {
      method: request.method,
      headers: request.headers ?? {},
      ...(request.body === undefined || request.method === "GET" ? {} : { body: request.body }),
      ...(request.timeoutMs === undefined ? {} : { signal: AbortSignal.timeout(request.timeoutMs) }),
    });
  } catch (error) {
    throw new HttpError(error instanceof Error ? error.message : String(error), false);
  }
  const headers: { [name: string]: string } = {};
  response.headers.forEach((value, key) => {
    headers[key.toLowerCase()] = value;
  });
  return { status: response.status, headers, body: await response.text() };
};
