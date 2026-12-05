// Runs workers as AWS Lambda invocations.
//
// A pool names a function, and each worker is one invocation of it, with the
// worker's arguments and environment as its payload: a function's environment
// is set on the function, not per call. The function is expected to run
// `coflux worker` with them, and return once it exits.
//
// The invocation is synchronous, and its request held open here until the
// function returns. That's the only way to know when an invocation has
// finished, and the response says whether the function failed, with the tail
// of its log. Nothing can stop an invocation from outside: the worker is asked
// to leave over its connection like any other, and the function's timeout is
// the hard bound, reported as the worker's expiry so that nothing it's given
// runs past it.
//
// The held requests are this object's memory. A host that restarts loses them,
// and an invocation it can't ask about is taken to be running until its
// timeout, and a margin, has passed.

import {
  type Aws,
  type AwsError,
  AwsFailure,
  type Connection,
  commonLaunchError,
  failureOf,
  unauthorized,
} from "./aws.ts";
import type {
  CheckRequest,
  CheckResult,
  HttpResponse,
  LaunchData,
  LaunchRequest,
  LaunchResult,
  Launcher,
  PollResult,
  StopResult,
  WorkerLauncher,
} from "./types.ts";
import { LOG_MAX_BYTES, LOG_TAIL_LINES, parseJson, sleep, truncateBytes } from "./util.ts";

const API_VERSION = "2015-03-31";

// How long a launch waits for Lambda to turn the invocation down. A synchronous
// invocation says nothing until the function returns, but a rejection
// (throttled, not found, not allowed) comes straight back.
const ACCEPT_WINDOW_MS = 500;
// How long past the function's timeout the response is waited for.
const RESPONSE_MARGIN_MS = 30_000;
// An invocation that can't be asked about is assumed to run until its timeout,
// and this, has passed.
const RESTART_GRACE_MS = 60_000;
// How long a function's configuration is reused for, so that a burst of
// launches makes one call for it.
const CONFIGURATION_TTL_MS = 60_000;
// How long a finished invocation's result is kept for a poll to find.
const RETENTION_MS = 600_000;
// The shortest function timeout a worker can do anything with: it's given
// nothing new in its last 30 seconds.
const MIN_TIMEOUT_MS = 60_000;

interface InvocationData {
  invocationId: string;
  function: string;
  qualifier: string | null;
  launchedAt: number;
  timeoutMs: number;
  expiresAt: number;
}

type Outcome = { ok: true; response: HttpResponse } | { ok: false; error: AwsError };

interface Invocation {
  outcome: Outcome | null;
  finishedAt: number | null;
  // Whether the launch has been answered, after which an exit is worth saying.
  answered: boolean;
  onExit: (() => void) | undefined;
}

class LaunchFailure extends Error {
  constructor(
    readonly code: string,
    readonly detail: string | null = null,
  ) {
    super(code);
  }
}

export class LambdaLauncher implements WorkerLauncher {
  private readonly invocations = new Map<string, Invocation>();
  private readonly configurations = new Map<string, { timeoutMs: number; until: number }>();

  constructor(private readonly aws: Aws) {}

  private connect(launcher: Launcher) {
    return this.aws.connect(launcher, (region) => `https://lambda.${region}.amazonaws.com`);
  }

  async launch({ launcher, env, args, onExit }: LaunchRequest): Promise<LaunchResult> {
    try {
      const connection = await this.connect(launcher);
      const timeoutMs = await this.functionTimeout(connection, launcher);
      if (timeoutMs < MIN_TIMEOUT_MS) {
        throw new LaunchFailure(
          "launch_function_timeout_too_short",
          `The function's timeout is ${Math.floor(timeoutMs / 1000)}s; ` +
            `a worker needs at least ${MIN_TIMEOUT_MS / 1000}s`,
        );
      }
      const data = await this.invoke(connection, launcher, env, args, timeoutMs, onExit);
      return { ok: true, data, launchedAt: data.launchedAt, expiresAt: data.expiresAt };
    } catch (error) {
      const { code, detail } = error instanceof LaunchFailure ? error : launchError(failureOf(error));
      return { ok: false, error: code, detail };
    }
  }

  // The function's configuration, read afresh: that it's there, ready to be
  // invoked, and has a timeout a worker can do something with.
  async check({ launcher }: CheckRequest): Promise<CheckResult> {
    try {
      const connection = await this.connect(launcher);
      const response = await this.aws.rest(
        connection,
        "lambda",
        "GET",
        functionPath(launcher, "configuration"),
        { query: qualifier(launcher) },
      );
      const configuration = parseJson(response.body);
      const seconds = configuration["Timeout"];
      if (!Number.isInteger(seconds) || (seconds as number) <= 0) throw new LaunchFailure("launch_api_error");
      if ((seconds as number) * 1000 < MIN_TIMEOUT_MS) {
        throw new LaunchFailure(
          "launch_function_timeout_too_short",
          `The function's timeout is ${seconds}s; a worker needs at least ${MIN_TIMEOUT_MS / 1000}s`,
        );
      }
      // Only a failed function won't be invoked. One that's pending (being
      // created or changed) soon will be, and one that's inactive (from not
      // being invoked for a while) is woken by an invocation, which launches
      // retry until it is.
      const state = configuration["State"];
      if (state === "Failed") {
        const reason = configuration["StateReason"];
        throw new LaunchFailure(
          "launch_function_not_ready",
          `The function has failed${typeof reason === "string" ? `: ${reason}` : ""}`,
        );
      }
      const name = configuration["FunctionArn"] ?? launcher["function"];
      const memory = configuration["MemorySize"];
      const waiting = typeof state === "string" && state !== "Active" ? `, ${state.toLowerCase()}` : "";
      return {
        ok: true,
        detail: `Function ${name}, timeout ${seconds}s${Number.isInteger(memory) ? `, memory ${memory} MB` : ""}${waiting}`,
      };
    } catch (error) {
      const { code, detail } = error instanceof LaunchFailure ? error : launchError(failureOf(error));
      return { ok: false, error: code, detail };
    }
  }

  // There's nothing to ask Lambda to do: an invocation can't be stopped. The
  // worker has been asked to leave over its connection, and the function's
  // timeout bounds it if it doesn't. Letting go of the held request would lose
  // the only word of when it has gone, and wouldn't stop the function either.
  async stop(): Promise<StopResult> {
    return { ok: true };
  }

  async poll(data: LaunchData): Promise<PollResult> {
    this.forgetOld();
    const invocation = data as InvocationData;
    const held = this.invocations.get(invocation.invocationId);
    if (!held) return byDeadline(invocation);
    if (held.outcome === null) return { status: "running" };
    const result = interpret(held.outcome, invocation);
    if (result.status === "exited") this.invocations.delete(invocation.invocationId);
    return result;
  }

  private forgetOld(): void {
    const now = Date.now();
    for (const [id, invocation] of this.invocations) {
      if (invocation.finishedAt !== null && now - invocation.finishedAt > RETENTION_MS) {
        this.invocations.delete(id);
      }
    }
  }

  // Keyed by the credentials as well as the function, since a name (unlike an
  // ARN) is only unique within an account.
  private async functionTimeout(connection: Connection, launcher: Launcher): Promise<number> {
    const key = [
      connection.endpoint,
      connection.credentials.accessKeyId,
      launcher["function"],
      launcher["qualifier"] ?? "",
    ].join("\0");
    const now = Date.now();
    const cached = this.configurations.get(key);
    if (cached && cached.until > now) return cached.timeoutMs;
    const response = await this.aws.rest(connection, "lambda", "GET", functionPath(launcher, "configuration"), {
      query: qualifier(launcher),
    });
    const seconds = parseJson(response.body)["Timeout"];
    if (!Number.isInteger(seconds) || (seconds as number) <= 0) throw new LaunchFailure("launch_api_error");
    const timeoutMs = (seconds as number) * 1000;
    this.configurations.set(key, { timeoutMs, until: now + CONFIGURATION_TTL_MS });
    return timeoutMs;
  }

  private async invoke(
    connection: Connection,
    launcher: Launcher,
    env: { [name: string]: string },
    args: string[],
    timeoutMs: number,
    onExit: (() => void) | undefined,
  ): Promise<InvocationData> {
    const invocationId = randomId();
    // Taken before the request is sent, so the expiry is never later than when
    // Lambda will end the function.
    const launchedAt = Date.now();
    const invocation: Invocation = { outcome: null, finishedAt: null, answered: false, onExit };
    this.invocations.set(invocationId, invocation);
    const request = this.aws
      .rest(connection, "lambda", "POST", functionPath(launcher, "invocations"), {
        query: qualifier(launcher),
        headers: {
          "content-type": "application/json",
          "x-amz-invocation-type": "RequestResponse",
          "x-amz-log-type": "Tail",
        },
        body: JSON.stringify({ env, args }),
        timeoutMs: timeoutMs + RESPONSE_MARGIN_MS,
        // The connection is quiet for as long as the function runs, and
        // without keepalives something in between may decide it's dead.
        keepAlive: true,
      })
      .then(
        (response): Outcome => ({ ok: true, response }),
        (error: unknown): Outcome => ({ ok: false, error: failureOf(error) }),
      )
      .then((outcome) => {
        invocation.outcome = outcome;
        invocation.finishedAt = Date.now();
        if (invocation.answered) invocation.onExit?.();
      });
    await Promise.race([request, sleep(ACCEPT_WINDOW_MS)]);
    invocation.answered = true;
    // Turned down: the only kind of answer that comes this quickly. One that
    // returned already is for a poll to make sense of like any other.
    const { outcome } = invocation;
    if (outcome && !outcome.ok) {
      this.invocations.delete(invocationId);
      throw new AwsFailure(outcome.error);
    }
    return {
      invocationId,
      function: launcher["function"] as string,
      qualifier: (launcher["qualifier"] as string | undefined) ?? null,
      launchedAt,
      timeoutMs,
      expiresAt: launchedAt + timeoutMs,
    };
  }
}

function randomId(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) =>
    b.toString(16).padStart(2, "0"),
  ).join("");
}

// A function named by ARN has colons in it, which are left as they are: see
// `sign` for why that's signed correctly.
function functionPath(launcher: Launcher, suffix: string): string {
  const name = encodeURIComponent(launcher["function"] as string).replace(/%3A/gi, ":");
  return `/${API_VERSION}/functions/${name}/${suffix}`;
}

const qualifier = (launcher: Launcher): [string, string][] =>
  typeof launcher["qualifier"] === "string" ? [["Qualifier", launcher["qualifier"]]] : [];

function byDeadline(data: InvocationData): PollResult {
  return Date.now() < (data.expiresAt ?? 0) + RESTART_GRACE_MS
    ? { status: "running" }
    : { status: "exited", error: null, logs: null };
}

function interpret(outcome: Outcome, data: InvocationData): PollResult {
  if (outcome.ok) {
    const { response } = outcome;
    if (response.headers["x-amz-function-error"] === undefined) {
      return { status: "exited", error: null, logs: null };
    }
    const payload = parseJson(response.body);
    const message = payload["errorMessage"];
    // Newer runtimes give a timeout a type, older ones only the message.
    const timedOut =
      payload["errorType"] === "Sandbox.Timedout" ||
      (typeof message === "string" && message.includes("Task timed out"));
    return {
      status: "exited",
      error: timedOut ? "timeout" : "function_error",
      logs: logTail(response) ?? errorDetail(payload),
    };
  }
  const { error } = outcome;
  // Turned down after the launch was accepted, which Lambda doesn't do, but if
  // it did, this is what it said.
  if (error.kind === "api") {
    return {
      status: "exited",
      error: `invoke_failed:${error.type ?? "unknown"}`,
      logs: error.message && truncateBytes(error.message, LOG_MAX_BYTES),
    };
  }
  // Never reached Lambda, so nothing was started.
  if (error.kind === "request_failed" && error.unsent) {
    return {
      status: "exited",
      error: "launch_request_failed",
      logs: truncateBytes(error.message, LOG_MAX_BYTES),
    };
  }
  // The held request was lost, the connection dropped say, which says nothing
  // about the function.
  return byDeadline(data);
}

function errorDetail(payload: { [key: string]: unknown }): string | null {
  const type = typeof payload["errorType"] === "string" ? payload["errorType"] : null;
  const message = typeof payload["errorMessage"] === "string" ? payload["errorMessage"] : null;
  if (type === null && message === null) return null;
  if (message === null) return type;
  return truncateBytes(type === null ? message : `${type}: ${message}`, LOG_MAX_BYTES);
}

// The last 4KB of the function's log, which Lambda returns with a synchronous
// invocation that asks for it.
function logTail(response: HttpResponse): string | null {
  const encoded = response.headers["x-amz-log-result"];
  if (!encoded) return null;
  let text: string;
  try {
    const binary = atob(encoded);
    text = new TextDecoder().decode(Uint8Array.from(binary, (c) => c.charCodeAt(0))).trim();
  } catch {
    return null;
  }
  if (text === "") return null;
  return truncateBytes(text.split("\n").slice(-LOG_TAIL_LINES).join("\n"), LOG_MAX_BYTES);
}

function launchError(error: AwsError): { code: string; detail: string | null } {
  const common = commonLaunchError(error);
  if (common) return { code: common.error, detail: common.detail };
  if (error.kind !== "api") return { code: "launch_api_error", detail: null };
  const { type, message } = error;
  let code = "launch_api_error";
  if (type === "ResourceNotFoundException") code = "launch_function_not_found";
  else if (type === "TooManyRequestsException" || type === "ThrottlingException") code = "launch_throttled";
  else if (type === "ResourceNotReadyException" || type === "ResourceConflictException") {
    code = "launch_function_not_ready";
  } else if (
    type !== null &&
    [
      "InvalidParameterValueException",
      "InvalidRequestContentException",
      "RequestTooLargeException",
      "UnsupportedMediaTypeException",
    ].includes(type)
  ) {
    code = "launch_invalid";
  } else if (type !== null && /^(EC2|ENI|Subnet|InvalidSubnet|InvalidSecurityGroup)/.test(type)) {
    code = "launch_network_error";
  } else if (type === "AccessDeniedException") code = "launch_forbidden";
  else if (unauthorized(type)) code = "launch_unauthorized";
  else if (type === "ServiceException") code = "launch_server_error";
  return { code, detail: message };
}
