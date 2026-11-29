// The launchers this host can run, by type: process and Docker here, since
// they need the machine itself, and the rest from @coflux/launchers, given
// what only the host can find out (credentials from its surroundings, the
// cluster it's in).

import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import {
  Aws,
  type Cluster,
  EcsLauncher,
  KubernetesLauncher,
  LambdaLauncher,
  type WorkerLauncher,
} from "@coflux/launchers";
import { awsSurroundings } from "./aws.ts";
import { DockerLauncher } from "./docker.ts";
import { nodeHttp } from "./http.ts";
import { ProcessLauncher } from "./process.ts";

const SERVICE_ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount";

// The cluster the engine itself runs in, through its service account, or else
// `kubectl proxy` on localhost.
async function localCluster(): Promise<Cluster> {
  if (!existsSync(`${SERVICE_ACCOUNT}/token`)) {
    return { url: "http://localhost:8001", token: null, ca: null, insecure: false };
  }
  const token = (await readFile(`${SERVICE_ACCOUNT}/token`, "utf8")).trim();
  return {
    url: "https://kubernetes.default.svc",
    token,
    ca: `${SERVICE_ACCOUNT}/ca.crt`,
    insecure: false,
  };
}

export class Launchers {
  private readonly launchers = new Map<string, WorkerLauncher>();
  private readonly processes: ProcessLauncher | null = null;

  constructor(
    types: string[],
    cliPath: string,
    // Where the process launcher keeps workers' output.
    logDir: string,
    env: NodeJS.ProcessEnv = process.env,
  ) {
    let aws: Aws | null = null;
    const awsClient = () =>
      (aws ??= new Aws(nodeHttp, {
        surroundings: awsSurroundings(nodeHttp, awsClient, env),
        ...(env["AWS_ENDPOINT_URL_STS"] ? { stsEndpoint: env["AWS_ENDPOINT_URL_STS"] } : {}),
      }));
    for (const type of types) {
      switch (type) {
        case "process":
          this.processes = new ProcessLauncher(cliPath, logDir);
          this.launchers.set(type, this.processes);
          break;
        case "docker":
          this.launchers.set(type, new DockerLauncher());
          break;
        case "kubernetes":
          this.launchers.set(type, new KubernetesLauncher(nodeHttp, localCluster));
          break;
        case "ecs":
          this.launchers.set(type, new EcsLauncher(awsClient()));
          break;
        case "lambda":
          this.launchers.set(type, new LambdaLauncher(awsClient()));
          break;
      }
    }
  }

  get(type: string): WorkerLauncher | undefined {
    return this.launchers.get(type);
  }

  stop(): void {
    this.processes?.stopAll();
  }
}
