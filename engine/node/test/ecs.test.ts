// What a failed ECS worker reports. ECS has no log API, so the launcher reads
// CloudWatch when it can and falls back to what ECS said about the stop when it
// can't; a log that can't be read must never fail a poll.

import assert from "node:assert/strict";
import { test } from "node:test";
import { Aws, EcsLauncher, type HttpClient, type HttpRequest, HttpError, type Launcher } from "@coflux/launchers";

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
  assert.match(logs!, /OutOfMemoryError: container killed/);
});

test("an ECS worker stopped for a reason that isn't a failure has no error or logs, and none are read", async () => {
  const { error, logs, logRequests } = await poll({ stopCode: "UserInitiated" });
  assert.equal(error, null);
  assert.equal(logs, null);
  assert.equal(logRequests.length, 0);
});
