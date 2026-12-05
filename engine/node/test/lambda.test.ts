// The Lambda launcher, against a stand-in for the Lambda API that holds each
// invocation until the test answers it.

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  Aws,
  type HttpClient,
  type HttpRequest,
  type HttpResponse,
  HttpError,
  type Launcher,
  LambdaLauncher,
} from "@coflux/launchers";

const ENV = { COFLUX_HOST: "coflux.example.com", COFLUX_SESSION: "token" };
const ARGS = ["myapp"];

const pool = (fields: { [key: string]: unknown } = {}): Launcher =>
  ({
    type: "lambda",
    function: "worker",
    region: "eu-west-1",
    credentials: { accessKeyId: "AKIATEST", secretAccessKey: "test-secret" },
    ...fields,
  }) as Launcher;

const apiError = (status: number, type: string, message: string) => ({
  status,
  headers: { "x-amzn-errortype": type },
  body: JSON.stringify({ Type: "User", message }),
});

// `configuration` answers for the function's configuration, and `invoke` for
// an invocation, which otherwise waits for `answer` or `fail`.
function fakeLambda(
  options: { timeout?: number; configuration?: Partial<HttpResponse>; invoke?: Partial<HttpResponse> } = {},
) {
  const requests: HttpRequest[] = [];
  const held: { resolve: (response: HttpResponse) => void; reject: (error: unknown) => void }[] = [];
  const http: HttpClient = async (request) => {
    requests.push(request);
    const path = new URL(request.url).pathname;
    if (path.endsWith("/configuration")) {
      return {
        status: 200,
        headers: {},
        body: JSON.stringify({ Timeout: options.timeout ?? 60 }),
        ...options.configuration,
      };
    }
    if (options.invoke) return { status: 200, headers: {}, body: "", ...options.invoke };
    return new Promise((resolve, reject) => held.push({ resolve, reject }));
  };
  const answer = async (response: Partial<HttpResponse>) => {
    held.shift()!.resolve({ status: 200, headers: {}, body: "{}", ...response });
    await new Promise((resolve) => setImmediate(resolve));
  };
  const fail = async (error: unknown) => {
    held.shift()!.reject(error);
    await new Promise((resolve) => setImmediate(resolve));
  };
  return { http, requests, answer, fail };
}

const of = (requests: HttpRequest[], suffix: string) =>
  requests.filter((r) => new URL(r.url).pathname.endsWith(suffix));

async function launched(fake = fakeLambda()) {
  const launcher = new LambdaLauncher(new Aws(fake.http));
  const result = await launcher.launch({ worker: "w", pool: "p", launcher: pool(), env: ENV, args: ARGS });
  assert.ok(result.ok);
  return { launcher, data: result.data, fake };
}

test("a Lambda function is invoked synchronously, with the worker in the payload", async () => {
  const fake = fakeLambda();
  const result = await new LambdaLauncher(new Aws(fake.http)).launch({
    worker: "w",
    pool: "p",
    launcher: pool({ qualifier: "live" }),
    env: ENV,
    args: ARGS,
  });
  const [configuration] = of(fake.requests, "/configuration");
  assert.equal(configuration!.method, "GET");
  assert.equal(new URL(configuration!.url).search, "?Qualifier=live");
  const [invoke] = of(fake.requests, "/invocations");
  assert.equal(invoke!.method, "POST");
  const url = new URL(invoke!.url);
  assert.equal(url.pathname, "/2015-03-31/functions/worker/invocations");
  assert.equal(url.search, "?Qualifier=live");
  assert.equal(invoke!.headers!["x-amz-invocation-type"], "RequestResponse");
  assert.equal(invoke!.headers!["x-amz-log-type"], "Tail");
  assert.match(invoke!.headers!["authorization"]!, /\/eu-west-1\/lambda\/aws4_request/);
  assert.deepEqual(JSON.parse(invoke!.body!), { env: ENV, args: ARGS });
  assert.ok(result.ok);
  const data = result.data as { function: string; qualifier: string; timeoutMs: number; launchedAt: number; expiresAt: number };
  assert.equal(data.function, "worker");
  assert.equal(data.qualifier, "live");
  assert.equal(data.timeoutMs, 60_000);
  assert.equal(data.expiresAt, data.launchedAt + 60_000);
});

test("a Lambda function named by ARN keeps its colons in the path", async () => {
  const arn = "arn:aws:lambda:eu-west-1:123456789012:function:worker";
  const fake = fakeLambda();
  await new LambdaLauncher(new Aws(fake.http)).launch({
    worker: "w",
    pool: "p",
    launcher: pool({ function: arn }),
    env: ENV,
    args: ARGS,
  });
  const [invoke] = of(fake.requests, "/invocations");
  assert.equal(new URL(invoke!.url).pathname, `/2015-03-31/functions/${arn}/invocations`);
});

test("a Lambda function with too short a timeout for a worker to do anything isn't invoked", async () => {
  const fake = fakeLambda({ timeout: 30 });
  const result = await new LambdaLauncher(new Aws(fake.http)).launch({
    worker: "w",
    pool: "p",
    launcher: pool(),
    env: ENV,
    args: ARGS,
  });
  assert.deepEqual(result, {
    ok: false,
    error: "launch_function_timeout_too_short",
    detail: "The function's timeout is 30s; a worker needs at least 60s",
  });
  assert.equal(of(fake.requests, "/invocations").length, 0);
});

test("a Lambda function's configuration is reused only with the same credentials", async () => {
  const fake = fakeLambda({ invoke: { body: "{}" } });
  const launcher = new LambdaLauncher(new Aws(fake.http));
  for (const accessKeyId of ["AKIAONE", "AKIAONE", "AKIATWO"]) {
    await launcher.launch({
      worker: "w",
      pool: "p",
      launcher: pool({ credentials: { accessKeyId, secretAccessKey: "s" } }),
      env: ENV,
      args: ARGS,
    });
  }
  assert.equal(of(fake.requests, "/configuration").length, 2);
});

test("Lambda not accepting the credentials fails the launch as unauthorized", async () => {
  const fake = fakeLambda({
    configuration: apiError(403, "UnrecognizedClientException", "The security token is invalid"),
  });
  const result = await new LambdaLauncher(new Aws(fake.http)).launch({
    worker: "w",
    pool: "p",
    launcher: pool(),
    env: ENV,
    args: ARGS,
  });
  assert.deepEqual(result, {
    ok: false,
    error: "launch_unauthorized",
    detail: "The security token is invalid",
  });
});

test("a Lambda invocation that returns without a function error is a worker that has exited cleanly", async () => {
  const { launcher, data, fake } = await launched();
  await fake.answer({ body: "null" });
  assert.deepEqual(await launcher.poll(data), { status: "exited", error: null, logs: null });
});

test("a Lambda function error without a log has the error's own message stand in for one", async () => {
  const { launcher, data, fake } = await launched();
  await fake.answer({
    headers: { "x-amz-function-error": "Unhandled" },
    body: JSON.stringify({ errorType: "RuntimeError", errorMessage: "worker exited with code 1" }),
  });
  assert.deepEqual(await launcher.poll(data), {
    status: "exited",
    error: "function_error",
    logs: "RuntimeError: worker exited with code 1",
  });
});

test("a Lambda function that ran out of time is reported as timed out", async () => {
  const { launcher, data, fake } = await launched();
  await fake.answer({
    headers: { "x-amz-function-error": "Unhandled" },
    body: JSON.stringify({ errorType: "Sandbox.Timedout", errorMessage: "Task timed out after 60.00 seconds" }),
  });
  const result = await launcher.poll(data);
  assert.equal(result.status === "exited" && result.error, "timeout");
});

test("a Lambda request that never reached Lambda is a failed launch, however late it's known", async () => {
  const { launcher, data, fake } = await launched();
  await fake.fail(new HttpError("connect ECONNREFUSED", true));
  assert.deepEqual(await launcher.poll(data), {
    status: "exited",
    error: "launch_request_failed",
    logs: "connect ECONNREFUSED",
  });
});

test("a Lambda request lost once it may have reached Lambda is assumed to be running", async () => {
  const { launcher, data, fake } = await launched();
  await fake.fail(new HttpError("socket hang up", false));
  assert.deepEqual(await launcher.poll(data), { status: "running" });
});

test("stopping a Lambda worker asks nothing of Lambda, which has no way to", async () => {
  const { launcher, data, fake } = await launched();
  const before = fake.requests.length;
  assert.deepEqual(await launcher.stop(), { ok: true });
  assert.equal(fake.requests.length, before);
  assert.deepEqual(await launcher.poll(data), { status: "running" });
});

test("a Lambda launch that's turned down fails with a code for what went wrong, and Lambda's own message", async () => {
  const cases: [string, Parameters<typeof fakeLambda>[0], string, string | null][] = [
    [
      "no such function",
      { configuration: apiError(404, "ResourceNotFoundException", "Function not found: nonexistent") },
      "launch_function_not_found",
      "Function not found: nonexistent",
    ],
    ["Lambda failing", { invoke: apiError(500, "ServiceException", "Try again") }, "launch_server_error", "Try again"],
    ["throttled", { invoke: apiError(429, "TooManyRequestsException", "Rate exceeded") }, "launch_throttled", "Rate exceeded"],
    [
      "being updated",
      { invoke: apiError(409, "ResourceConflictException", "The operation cannot be performed at this time.") },
      "launch_function_not_ready",
      "The operation cannot be performed at this time.",
    ],
    [
      "an unreadable request",
      { invoke: apiError(400, "InvalidRequestContentException", "Could not parse request body") },
      "launch_invalid",
      "Could not parse request body",
    ],
    [
      "no network for it",
      { invoke: apiError(502, "SubnetIPAddressLimitReachedException", "No addresses left") },
      "launch_network_error",
      "No addresses left",
    ],
    ["not allowed", { invoke: apiError(403, "AccessDeniedException", "No.") }, "launch_forbidden", "No."],
    ["something else", { invoke: apiError(400, "NovelException", "Hm.") }, "launch_api_error", "Hm."],
    ["no timeout in its configuration", { configuration: { body: "{}" } }, "launch_api_error", null],
  ];
  for (const [name, options, error, detail] of cases) {
    const fake = fakeLambda(options);
    const result = await new LambdaLauncher(new Aws(fake.http)).launch({
      worker: "w",
      pool: "p",
      launcher: pool(),
      env: ENV,
      args: ARGS,
    });
    assert.deepEqual(result, { ok: false, error, detail }, name);
  }
});

test("a Lambda pool is checked against the function's configuration, read afresh, without invoking it", async () => {
  let configuration: Partial<HttpResponse> = {};
  const requests: HttpRequest[] = [];
  const launcher = new LambdaLauncher(
    new Aws(async (request) => {
      requests.push(request);
      return { status: 200, headers: {}, body: "{}", ...configuration };
    }),
  );
  const check = (body: unknown, status = 200, headers: { [name: string]: string } = {}) => {
    configuration = { status, headers, body: JSON.stringify(body) };
    return launcher.check({ pool: "p", launcher: pool(), env: ENV, args: ARGS });
  };
  const arn = "arn:aws:lambda:eu-west-1:123456789012:function:worker";
  assert.deepEqual(await check({ FunctionArn: arn, Timeout: 300, MemorySize: 1024, State: "Active" }), {
    ok: true,
    detail: `Function ${arn}, timeout 300s, memory 1024 MB`,
  });
  assert.deepEqual(await check({ Timeout: 45, State: "Active" }), {
    ok: false,
    error: "launch_function_timeout_too_short",
    detail: "The function's timeout is 45s; a worker needs at least 60s",
  });
  // One that's pending, or inactive from going uninvoked, will be invoked.
  assert.deepEqual(await check({ FunctionArn: arn, Timeout: 300, State: "Inactive" }), {
    ok: true,
    detail: `Function ${arn}, timeout 300s, inactive`,
  });
  assert.deepEqual(await check({ FunctionArn: arn, Timeout: 300, State: "Pending" }), {
    ok: true,
    detail: `Function ${arn}, timeout 300s, pending`,
  });
  assert.deepEqual(await check({ Timeout: 300, State: "Failed", StateReason: "The role can't be assumed." }), {
    ok: false,
    error: "launch_function_not_ready",
    detail: "The function has failed: The role can't be assumed.",
  });
  const missing = apiError(404, "ResourceNotFoundException", "Function not found: worker");
  configuration = missing;
  assert.deepEqual(await launcher.check({ pool: "p", launcher: pool(), env: ENV, args: ARGS }), {
    ok: false,
    error: "launch_function_not_found",
    detail: "Function not found: worker",
  });
  assert.equal(of(requests, "/configuration").length, 6, "read every time");
  assert.equal(of(requests, "/invocations").length, 0);
});

test("a Lambda invocation that fails once it's been accepted is reported with what Lambda said", async () => {
  const { launcher, data, fake } = await launched();
  await fake.answer(apiError(500, "ServiceException", "Lost it"));
  assert.deepEqual(await launcher.poll(data), {
    status: "exited",
    error: "invoke_failed:ServiceException",
    logs: "Lost it",
  });
});
