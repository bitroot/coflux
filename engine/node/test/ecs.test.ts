// The ECS launcher: tasks run, stopped and read back, against stand-ins for
// ECS and CloudWatch. ECS has no log API, so a failed worker's log is read from
// CloudWatch when it can be, and otherwise what ECS said about the stop stands
// in; a log that can't be read must never fail a poll.

import assert from "node:assert/strict";
import { type IncomingHttpHeaders, createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { test } from "node:test";
import { Aws, EcsLauncher, type HttpClient, type HttpRequest, HttpError, type Launcher } from "@coflux/launchers";
import { Launchers } from "../src/launchers/index.ts";

const LAUNCHER = {
  type: "ecs",
  region: "eu-west-1",
  cluster: "coflux",
  taskDefinition: "coflux-worker",
  credentials: { accessKeyId: "AKIATEST", secretAccessKey: "test-secret" },
} as Launcher;

const DATA = {
  taskArn: "arn:aws:ecs:eu-west-1:123456789012:task/coflux/abc123",
  cluster: "coflux",
  containerName: "worker",
};

const FALLBACK = "Essential container in task exited";

type Answer = { status: number; body: unknown } | "unreachable";

interface Options {
  stopCode?: string;
  logDriver?: string | null;
  logOptions?: { [key: string]: string | null };
  containerReason?: string;
  definition?: Answer;
  logs?: Answer;
  events?: { message: string }[];
}

// ECS and CloudWatch together, told apart by the operation each is asked for.
function fakeAws(options: Options = {}) {
  const logRequests: HttpRequest[] = [];
  const reply = (answer: Answer) => {
    if (answer === "unreachable") throw new HttpError("connect ECONNREFUSED", true);
    return { status: answer.status, headers: {}, body: JSON.stringify(answer.body) };
  };
  const http: HttpClient = async (request) => {
    switch (request.headers!["x-amz-target"]) {
      case "AmazonEC2ContainerServiceV20141113.DescribeTasks":
        return reply({ status: 200, body: describeTasks(options) });
      case "AmazonEC2ContainerServiceV20141113.DescribeTaskDefinition":
        return reply(options.definition ?? { status: 200, body: describeTaskDefinition(options) });
      case "Logs_20140328.GetLogEvents":
        logRequests.push(request);
        return reply(
          options.logs ?? {
            status: 200,
            body: {
              events: options.events ?? [
                { message: "Usage:" },
                { message: "  coflux worker" },
                { message: "unknown flag: --all-modules" },
              ],
            },
          },
        );
      default:
        throw new Error(`unexpected request: ${request.url}`);
    }
  };
  return { http, logRequests };
}

function describeTasks({ stopCode = "EssentialContainerExited", containerReason }: Options) {
  return {
    tasks: [
      {
        taskArn: DATA.taskArn,
        taskDefinitionArn: "arn:aws:ecs:eu-west-1:123456789012:task-definition/w:1",
        lastStatus: "STOPPED",
        stopCode,
        stoppedReason: FALLBACK,
        containers: [{ name: "worker", exitCode: 1, ...(containerReason ? { reason: containerReason } : {}) }],
      },
    ],
  };
}

function describeTaskDefinition({ logDriver = "awslogs", logOptions = {} }: Options) {
  const options = Object.fromEntries(
    Object.entries({ "awslogs-group": "/coflux/worker", "awslogs-stream-prefix": "worker", ...logOptions }).filter(
      ([, value]) => value !== null,
    ),
  );
  const container =
    logDriver === null ? { name: "worker" } : { name: "worker", logConfiguration: { logDriver, options } };
  return { taskDefinition: { containerDefinitions: [container] } };
}

async function poll(options: Options = {}) {
  const fake = fakeAws(options);
  const result = await new EcsLauncher(new Aws(fake.http)).poll(DATA, LAUNCHER);
  assert.equal(result.status, "exited");
  return { ...(result as { error: string | null; logs: string | null }), logRequests: fake.logRequests };
}

test("an ECS worker whose container exited reports the tail of its CloudWatch log stream", async () => {
  const { error, logs } = await poll();
  assert.equal(error, "exit_code:1");
  assert.equal(logs, "Usage:\n  coflux worker\nunknown flag: --all-modules");
});

test("an ECS worker's log is read from the stream the awslogs driver writes to", async () => {
  const { logRequests } = await poll();
  const body = JSON.parse(logRequests[0]!.body!);
  assert.equal(body.logGroupName, "/coflux/worker");
  assert.equal(body.logStreamName, "worker/worker/abc123");
  assert.equal(body.startFromHead, false);
});

test("an ECS worker's log is read from, and signed for, the region the logs are in", async () => {
  const { logRequests } = await poll({ logOptions: { "awslogs-region": "us-east-1" } });
  assert.equal(logRequests[0]!.url, "https://logs.us-east-1.amazonaws.com");
  assert.match(logRequests[0]!.headers!["authorization"]!, /\/us-east-1\/logs\/aws4_request/);
});

test("an ECS worker whose log can't be read falls back to what ECS said about the stop", async () => {
  const cases: [string, Options][] = [
    ["not allowed to read it", { logs: { status: 400, body: { __type: "AccessDeniedException" } } }],
    ["CloudWatch unreachable", { logs: "unreachable" }],
    ["no log configuration", { logDriver: null }],
    ["logged elsewhere", { logDriver: "awsfirelens" }],
    ["no stream prefix", { logOptions: { "awslogs-stream-prefix": null } }],
    ["task definition not described", { definition: { status: 400, body: { __type: "AccessDeniedException" } } }],
    ["events not delivered yet", { events: [] }],
  ];
  for (const [name, options] of cases) {
    const { error, logs } = await poll(options);
    assert.equal(error, "exit_code:1", name);
    assert.equal(logs, `${FALLBACK} - exit code 1`, name);
  }
});

test("an ECS worker's fallback includes the container's own reason, where anything specific is", async () => {
  const { error, logs } = await poll({ logDriver: null, containerReason: "OutOfMemoryError: container killed" });
  assert.equal(error, "oom_killed");
  assert.equal(logs, `${FALLBACK} - OutOfMemoryError: container killed - exit code 1`);
});

test("an ECS worker stopped for a reason that isn't a failure has no error or logs, and none are read", async () => {
  const { error, logs, logRequests } = await poll({ stopCode: "UserInitiated" });
  assert.equal(error, null);
  assert.equal(logs, null);
  assert.equal(logRequests.length, 0);
});

// ECS over HTTP, answering each operation as `answers` says, or else as a
// cluster with one task definition would, and keeping what it was asked.

const ARN = "arn:aws:ecs:us-east-1:123456789012:task/test-cluster/abc123";

type Reply = [status: number, body: unknown];
type Answers = { [action: string]: (body: any) => Reply };

const ECS_DEFAULTS: Answers = {
  DescribeTaskDefinition: () => [200, { taskDefinition: { containerDefinitions: [{ name: "worker" }] } }],
  RunTask: () => [200, { tasks: [{ taskArn: ARN, lastStatus: "PROVISIONING" }], failures: [] }],
  StopTask: () => [200, { task: { taskArn: ARN } }],
  DescribeTasks: () => [200, { tasks: [{ taskArn: ARN, lastStatus: "RUNNING" }], failures: [] }],
};

async function ecsServer(answers: Answers = {}) {
  const requests: { action: string; body: any; headers: IncomingHttpHeaders }[] = [];
  const server = createServer((request, response) => {
    let text = "";
    request.on("data", (chunk) => (text += chunk));
    request.on("end", () => {
      const action = String(request.headers["x-amz-target"]).split(".").pop()!;
      const body = JSON.parse(text);
      requests.push({ action, body, headers: request.headers });
      const answer = answers[action] ?? ECS_DEFAULTS[action];
      const [status, reply] = answer
        ? answer(body)
        : [400, { __type: "InvalidParameterException", message: `Unknown action ${action}` }];
      response.writeHead(status, { "content-type": "application/x-amz-json-1.1" }).end(JSON.stringify(reply));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return {
    endpoint: `http://127.0.0.1:${port}`,
    of: (action: string) => requests.filter((r) => r.action === action),
    close: () => new Promise((resolve) => server.close(resolve)),
  };
}

const CLUSTER = {
  type: "ecs",
  cluster: "test-cluster",
  taskDefinition: "worker-task",
  region: "us-east-1",
  credentials: { accessKeyId: "AKIATEST", secretAccessKey: "test-secret-key" },
};

const WORKER_ENV = { COFLUX_HOST: "p.localhost:7777", COFLUX_WORKSPACE: "default", COFLUX_SESSION: "s.t" };

// The ECS launcher as the host has it.
const hostEcs = () => new Launchers(["ecs"], "coflux", tmpdir(), { AWS_EC2_METADATA_DISABLED: "true" }).get("ecs")!;

test("an ECS worker is a task run from the pool's task definition, with its modules as the command and what it needs to connect as its environment, in a signed request", async () => {
  const ecs = await ecsServer();
  try {
    const launcher = {
      ...CLUSTER,
      endpoint: ecs.endpoint,
      subnets: ["subnet-1", "subnet-2"],
      securityGroups: ["sg-1"],
      assignPublicIp: true,
    } as Launcher;
    const result = await hostEcs().launch({ worker: "w", pool: "ecs-pool", launcher, env: WORKER_ENV, args: ["test"] });
    assert.deepEqual(result, { ok: true, data: { taskArn: ARN, cluster: "test-cluster", containerName: "worker" } });
    // Without a container named, the task definition says which to override.
    assert.deepEqual(
      ecs.of("DescribeTaskDefinition").map((r) => r.body),
      [{ taskDefinition: "worker-task" }],
    );
    const [run] = ecs.of("RunTask");
    assert.deepEqual(run!.body, {
      cluster: "test-cluster",
      taskDefinition: "worker-task",
      count: 1,
      overrides: {
        containerOverrides: [
          {
            name: "worker",
            command: ["test"],
            environment: [
              { name: "COFLUX_HOST", value: "p.localhost:7777" },
              { name: "COFLUX_WORKSPACE", value: "default" },
              { name: "COFLUX_SESSION", value: "s.t" },
            ],
          },
        ],
      },
      startedBy: "coflux:ecs-pool",
      launchType: "FARGATE",
      networkConfiguration: {
        awsvpcConfiguration: { subnets: ["subnet-1", "subnet-2"], assignPublicIp: "ENABLED", securityGroups: ["sg-1"] },
      },
    });
    const { headers } = run!;
    assert.equal(headers["content-type"], "application/x-amz-json-1.1");
    assert.equal(headers["x-amz-target"], "AmazonEC2ContainerServiceV20141113.RunTask");
    assert.match(headers["authorization"]!, /^AWS4-HMAC-SHA256 Credential=AKIATEST\/\d{8}\/us-east-1\/ecs\/aws4_request, /);
    assert.match(String(headers["x-amz-date"]), /^\d{8}T\d{6}Z$/);
  } finally {
    await ecs.close();
  }
});

test("a capacity provider is a strategy rather than a launch type, and a named container isn't looked up", async () => {
  const ecs = await ecsServer();
  try {
    const launch = (fields: object) =>
      hostEcs().launch({
        worker: "w",
        pool: "p",
        launcher: { ...CLUSTER, endpoint: ecs.endpoint, ...fields } as Launcher,
        env: {},
        args: ["--all-modules"],
      });
    await launch({ capacityProvider: "FARGATE_SPOT", containerName: "app", platformVersion: "1.4.0" });
    assert.equal(ecs.of("DescribeTaskDefinition").length, 0);
    const [spot] = ecs.of("RunTask");
    assert.deepEqual(spot!.body.capacityProviderStrategy, [{ capacityProvider: "FARGATE_SPOT", weight: 1 }]);
    assert.ok(!("launchType" in spot!.body));
    assert.ok(!("networkConfiguration" in spot!.body));
    assert.equal(spot!.body.platformVersion, "1.4.0");
    assert.equal(spot!.body.overrides.containerOverrides[0].name, "app");

    await launch({ launchType: "EC2", containerName: "app", subnets: ["subnet-1"] });
    const [, ec2] = ecs.of("RunTask");
    assert.equal(ec2!.body.launchType, "EC2");
    assert.deepEqual(ec2!.body.networkConfiguration, {
      awsvpcConfiguration: { subnets: ["subnet-1"], assignPublicIp: "DISABLED" },
    });
  } finally {
    await ecs.close();
  }
});

test("an ECS launch that's turned down fails with a code for what went wrong, and ECS's own message", async () => {
  const refused = (type: string, message: string, status = 400) => () => [status, { __type: type, message }] as Reply;
  const cases: [string, Answers, string, string | null][] = [
    [
      "no such cluster",
      { RunTask: refused("ClusterNotFoundException", "Cluster not found.") },
      "launch_cluster_not_found",
      "Cluster not found.",
    ],
    // ECS only says that a missing task definition couldn't be described.
    [
      "task definition not described",
      { DescribeTaskDefinition: refused("ClientException", "Unable to describe task definition.") },
      "launch_task_definition_not_found",
      "Unable to describe task definition.",
    ],
    [
      "task definition not found",
      { RunTask: refused("ClientException", "TaskDefinition not found.") },
      "launch_task_definition_not_found",
      "TaskDefinition not found.",
    ],
    ["some other client error", { RunTask: refused("ClientException", "Bad request.") }, "launch_invalid", "Bad request."],
    [
      "a namespaced type",
      { RunTask: refused("com.amazonaws.ecs#InvalidParameterException:", "subnets are wrong") },
      "launch_invalid",
      "subnets are wrong",
    ],
    ["not allowed", { RunTask: refused("AccessDeniedException", "No.") }, "launch_forbidden", "No."],
    ["bad credentials", { RunTask: refused("UnrecognizedClientException", "Who?") }, "launch_unauthorized", "Who?"],
    ["throttled", { RunTask: refused("ThrottlingException", "Slow down.") }, "launch_throttled", "Slow down."],
    ["ECS failing", { RunTask: refused("ServerException", "Oops.", 500) }, "launch_server_error", "Oops."],
    ["nothing said", { RunTask: () => [500, {}] }, "launch_api_error", null],
    [
      "nowhere to place it",
      { RunTask: () => [200, { tasks: [], failures: [{ reason: "RESOURCE:MEMORY", detail: "No capacity." }] }] },
      "launch_failed:RESOURCE:MEMORY",
      "No capacity.",
    ],
    ["no task and no reason", { RunTask: () => [200, { tasks: [], failures: [] }] }, "launch_api_error", null],
    [
      "no container to override",
      { DescribeTaskDefinition: () => [200, { taskDefinition: { containerDefinitions: [] } }] },
      "launch_no_container",
      null,
    ],
  ];
  for (const [name, answers, error, detail] of cases) {
    const ecs = await ecsServer(answers);
    try {
      const launcher = { ...CLUSTER, endpoint: ecs.endpoint } as Launcher;
      const result = await hostEcs().launch({ worker: "w", pool: "p", launcher, env: {}, args: [] });
      assert.deepEqual(result, { ok: false, error, detail }, name);
    } finally {
      await ecs.close();
    }
  }
});

test("an ECS launch that can't be made at all says why", async () => {
  // A port with nothing listening on it: the request never reached ECS.
  const ecs = await ecsServer();
  await ecs.close();
  const unreachable = await hostEcs().launch({
    worker: "w",
    pool: "p",
    launcher: { ...CLUSTER, endpoint: ecs.endpoint } as Launcher,
    env: {},
    args: [],
  });
  assert.equal(unreachable.ok, false);
  assert.equal(!unreachable.ok && unreachable.error, "launch_request_failed");
  assert.match(!unreachable.ok ? String(unreachable.detail) : "", /ECONNREFUSED/);

  const noCredentials = await new EcsLauncher(new Aws(async () => assert.fail("nothing to ask"))).launch({
    worker: "w",
    pool: "p",
    launcher: { ...CLUSTER, credentials: undefined } as Launcher,
    env: {},
    args: [],
  });
  assert.deepEqual(noCredentials, {
    ok: false,
    error: "launch_credentials_missing",
    detail: "The pool names no credentialsSecrets, and the engine has no credentials of its own",
  });
});

test("an ECS worker is stopped by asking ECS to stop its task, and one that's already gone counts as stopped", async () => {
  const refused = (type: string, message: string) => () => [400, { __type: type, message }] as Reply;
  const cases: [string, Answers, unknown][] = [
    ["stopped", {}, { ok: true }],
    [
      "already gone",
      { StopTask: refused("InvalidParameterException", "The referenced task was not found.") },
      { ok: true },
    ],
    ["refused as invalid", { StopTask: refused("InvalidParameterException", "Bad cluster.") }, { ok: false, error: "stop_invalid" }],
    ["not allowed", { StopTask: refused("AccessDeniedException", "No.") }, { ok: false, error: "api_error:AccessDeniedException" }],
    ["ECS failing without a word", { StopTask: () => [503, {}] }, { ok: false, error: "api_status:503" }],
  ];
  for (const [name, answers, expected] of cases) {
    const ecs = await ecsServer(answers);
    try {
      const launcher = { ...CLUSTER, endpoint: ecs.endpoint } as Launcher;
      const data = { taskArn: ARN, cluster: "test-cluster", containerName: "worker" };
      assert.deepEqual(await hostEcs().stop(data, launcher), expected, name);
      assert.deepEqual(
        ecs.of("StopTask").map((r) => r.body),
        [{ cluster: "test-cluster", task: ARN, reason: "Stopped by Coflux" }],
        name,
      );
    } finally {
      await ecs.close();
    }
  }
  const gone = await ecsServer();
  await gone.close();
  const data = { taskArn: ARN, cluster: "test-cluster", containerName: "worker" };
  assert.deepEqual(await hostEcs().stop(data, { ...CLUSTER, endpoint: gone.endpoint } as Launcher), {
    ok: false,
    error: "request_failed",
  });
});

test("an ECS task is running until it's stopped, and one ECS no longer remembers has gone without a word", async () => {
  const described = (body: unknown) => ({ DescribeTasks: () => [200, body] as Reply });
  const cases: [string, Answers, unknown][] = [
    ["running", {}, { status: "running" }],
    [
      "provisioning",
      described({ tasks: [{ lastStatus: "PROVISIONING" }] }),
      { status: "running", detail: "PROVISIONING" },
    ],
    ["aged out", described({ tasks: [], failures: [{ reason: "MISSING" }] }), { status: "exited", error: null, logs: null }],
    ["not described", described({ tasks: [], failures: [{ reason: "OTHER" }] }), { status: "failed", reason: "describe_failed:OTHER" }],
    ["nothing said", described({}), { status: "failed", reason: "unexpected_response" }],
    [
      "refused",
      { DescribeTasks: () => [400, { __type: "AccessDeniedException", message: "No." }] },
      { status: "failed", reason: "api_error:AccessDeniedException" },
    ],
  ];
  for (const [name, answers, expected] of cases) {
    const ecs = await ecsServer(answers);
    try {
      const data = { taskArn: ARN, cluster: "test-cluster", containerName: "worker" };
      assert.deepEqual(await hostEcs().poll(data, { ...CLUSTER, endpoint: ecs.endpoint } as Launcher), expected, name);
    } finally {
      await ecs.close();
    }
  }
});

test("an ECS task's stop is read for whether it failed, and how", async () => {
  const cases: [Record<string, unknown>, string | null][] = [
    [{ stopCode: "UserInitiated", containers: [{ name: "worker", exitCode: 143 }] }, null],
    [{ stopCode: "ServiceSchedulerInitiated" }, null],
    [{ stopCode: "SpotInterruption" }, "spot_interrupted"],
    [{ stopCode: "TerminationNotice" }, "spot_interrupted"],
    [{ stopCode: "TaskFailedToStart", stoppedReason: "CannotPullContainerError: no such image" }, "image_pull_error"],
    [{ stopCode: "TaskFailedToStart", stoppedReason: "ResourceInitializationError: no secret" }, "resource_initialization_error"],
    [{ stopCode: "TaskFailedToStart", stoppedReason: "CannotStartContainerError: bad entrypoint" }, "container_start_error"],
    [{ stopCode: "TaskFailedToStart", stoppedReason: "Something else" }, "task_failed_to_start"],
    [{ stopCode: "TaskFailedToStart" }, "task_failed_to_start"],
    [{ stopCode: "EssentialContainerExited", containers: [{ name: "worker", exitCode: 0 }] }, null],
    [{ stopCode: "EssentialContainerExited", containers: [{ name: "worker" }] }, "container_exited"],
    [{ stopCode: "EssentialContainerExited" }, "container_exited"],
    // Another container's exit code, where the worker's own isn't there.
    [{ stopCode: "EssentialContainerExited", containers: [{ name: "sidecar", exitCode: 2 }] }, "exit_code:2"],
    // A stop code it doesn't know of: the container's exit, or else whether ECS
    // gave a reason.
    [{ stopCode: "Novel", containers: [{ name: "worker", exitCode: 1 }] }, "exit_code:1"],
    [{ stopCode: "Novel", stoppedReason: "Scaling activity", containers: [{ name: "worker", exitCode: 0 }] }, "task_stopped"],
    [{ stopCode: "Novel", containers: [{ name: "worker", exitCode: 0 }] }, null],
  ];
  for (const [task, error] of cases) {
    const ecs = await ecsServer({
      DescribeTasks: () => [200, { tasks: [{ taskArn: ARN, lastStatus: "STOPPED", ...task }] }],
    });
    try {
      const data = { taskArn: ARN, cluster: "test-cluster", containerName: "worker" };
      const result = await hostEcs().poll(data, { ...CLUSTER, endpoint: ecs.endpoint } as Launcher);
      assert.equal(result.status, "exited", JSON.stringify(task));
      assert.equal(result.status === "exited" && result.error, error, JSON.stringify(task));
    } finally {
      await ecs.close();
    }
  }
});

test("an ECS pool is checked against its task definition and cluster, without running a task", async () => {
  const definition = (fields: { [key: string]: unknown } = {}): Reply => [
    200,
    {
      taskDefinition: {
        family: "worker-task",
        revision: 3,
        networkMode: "awsvpc",
        containerDefinitions: [{ name: "worker" }],
        ...fields,
      },
    },
  ];
  const active: Reply = [200, { clusters: [{ status: "ACTIVE" }], failures: [] }];
  const cases: [string, Answers, { [key: string]: unknown }, unknown][] = [
    [
      "ready",
      { DescribeTaskDefinition: () => definition(), DescribeClusters: () => active },
      { subnets: ["subnet-1"] },
      { ok: true, detail: "Task definition worker-task:3, container worker, cluster test-cluster" },
    ],
    [
      "describing the cluster isn't allowed",
      {
        DescribeTaskDefinition: () => definition(),
        DescribeClusters: () => [400, { __type: "AccessDeniedException", message: "No." }],
      },
      { subnets: ["subnet-1"] },
      { ok: true, detail: "Task definition worker-task:3, container worker, cluster test-cluster" },
    ],
    [
      "describing the task definition isn't allowed, which a launch naming its container doesn't need",
      {
        DescribeTaskDefinition: () => [400, { __type: "AccessDeniedException", message: "No." }],
        DescribeClusters: () => active,
      },
      { containerName: "app" },
      {
        ok: true,
        detail: `Task definition ${CLUSTER.taskDefinition} (not allowed to describe it), container app, cluster test-cluster`,
      },
    ],
    [
      "describing the task definition isn't allowed, which a launch not naming its container needs",
      {
        DescribeTaskDefinition: () => [400, { __type: "AccessDeniedException", message: "No." }],
        DescribeClusters: () => active,
      },
      {},
      { ok: false, error: "launch_forbidden", detail: "No." },
    ],
    [
      "awsvpc without subnets",
      { DescribeTaskDefinition: () => definition(), DescribeClusters: () => active },
      {},
      {
        ok: false,
        error: "launch_invalid",
        detail: "The task definition uses awsvpc networking, so the pool needs subnets",
      },
    ],
    [
      "no such container",
      { DescribeTaskDefinition: () => definition({ networkMode: "bridge" }), DescribeClusters: () => active },
      { containerName: "app" },
      { ok: false, error: "launch_no_container", detail: "The task definition has no container named app" },
    ],
    [
      "no such task definition",
      {
        DescribeTaskDefinition: () => [400, { __type: "ClientException", message: "Unable to describe task definition." }],
      },
      {},
      { ok: false, error: "launch_task_definition_not_found", detail: "Unable to describe task definition." },
    ],
    [
      "no such cluster",
      {
        DescribeTaskDefinition: () => definition(),
        DescribeClusters: () => [200, { clusters: [], failures: [{ reason: "MISSING" }] }],
      },
      { subnets: ["subnet-1"] },
      { ok: false, error: "launch_cluster_not_found", detail: null },
    ],
    [
      "inactive cluster",
      {
        DescribeTaskDefinition: () => definition(),
        DescribeClusters: () => [200, { clusters: [{ status: "INACTIVE" }], failures: [] }],
      },
      { subnets: ["subnet-1"] },
      { ok: false, error: "launch_cluster_inactive", detail: "The cluster is inactive" },
    ],
  ];
  for (const [name, answers, fields, expected] of cases) {
    const ecs = await ecsServer(answers);
    try {
      const launcher = { ...CLUSTER, endpoint: ecs.endpoint, ...fields } as Launcher;
      const result = await hostEcs().check({ pool: "p", launcher, env: {}, args: ["test"] });
      assert.deepEqual(result, expected, name);
      assert.equal(ecs.of("RunTask").length, 0, name);
    } finally {
      await ecs.close();
    }
  }
});
