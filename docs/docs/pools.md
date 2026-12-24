# Pools

A _pool_ defines a configuration for automatically launching workers in a workspace. Instead of manually starting workers, you can configure a pool and the engine will launch and manage workers on your behalf.

## Configuring a pool

Pools are configured using the CLI. Use `--type` to specify the launcher type and `--set` to configure launcher-specific fields:

```bash
coflux pools create mypool --type process \
  --set directory=/path/to/project \
  --modules myapp.workflows,myapp.tasks
```

### Launcher types

Each pool has a _launcher_ that determines how workers are started. The engine must be configured to allow the relevant launcher type (`COFLUX_LAUNCHER_TYPES`).

:::note[Coflux Cloud]
On Coflux Cloud, pools can use the ECS and Lambda launchers, and launched workers connect back to the project's own host unless `engineHost` says otherwise. Docker and process pools need a machine of the engine's own, and a Kubernetes pool needs the cluster's API server to be open to the engine, and its certificate trusted by it, which Cloud can't be told to do for a cluster's own CA. Workers can still be run in a cluster, by starting them there (as a Deployment, say) rather than having a pool launch them. The engine has no AWS credentials of its own there, but each project is an OpenID Connect issuer, so an ECS or Lambda pool needs either a `roleArn` that [trusts the project](#assuming-a-role-with-the-engines-identity), or `credentialsSecrets` (optionally with a `roleArn` to assume with those credentials). A pool's `endpoint` can't be set there: its launcher's API is always called where AWS has it.
:::

#### Docker launcher

Launches workers as Docker containers:

```bash
coflux pools create mypool --type docker \
  --set image=myorg/myapp:latest \
  --set dockerHost=tcp://docker:2375 \
  --modules myapp.workflows
```

| Field | Description |
|-------|-------------|
| `image` | Docker image to run |
| `dockerHost` | Docker host (default: local socket) |
| `networkMode` | Container network mode (default: `host`) |

The default `host` network mode lets workers reach an engine running on the same
machine without further configuration. It isn't available on Docker Desktop,
where containers run inside a VM — there, set `networkMode` to `bridge` and
point `engineHost` at `host.docker.internal`.

#### Process launcher

Launches workers as local processes:

```bash
coflux pools create mypool --type process \
  --set directory=/path/to/project \
  --modules myapp.workflows
```

| Field | Description |
|-------|-------------|
| `directory` | Working directory for the worker process |

#### Kubernetes launcher

:::note
The Kubernetes launcher is experimental — the API may change based on feedback.
:::

Launches workers as Kubernetes Jobs:

```bash
coflux pools create mypool --type kubernetes \
  --set image=myorg/myapp:latest \
  --set namespace=coflux-workers \
  --set engineHost=coflux-engine.coflux.svc:7777 \
  --set engineSecure=false \
  --modules myapp.workflows
```

Workers connect to `engineHost` over TLS unless it's `localhost`, so an
engine reached as a plain service inside the cluster, as here, needs
`engineSecure=false`.

When the Coflux engine runs inside Kubernetes, it automatically uses in-cluster authentication. For an engine outside the cluster, provide the API server URL and name a [secret](#secrets) holding a bearer token:

```bash
coflux secrets set k8s-token --workspaces '*' < /path/to/token

coflux pools create mypool --type kubernetes \
  --set image=myorg/myapp:latest \
  --set apiServer=https://my-cluster.example.com:6443 \
  --set tokenSecret=k8s-token \
  --set engineHost=coflux.example.com:7777 \
  --modules myapp.workflows
```

| Field | Description |
|-------|-------------|
| `image` | Container image to run |
| `namespace` | Kubernetes namespace (default: `default`) |
| `apiServer` | Kubernetes API server URL (default: in-cluster) |
| `tokenSecret` | Name of the secret holding the bearer token |
| `caCert` | Path, on the engine's host, to a CA certificate file for TLS verification |
| `insecure` | Skip TLS verification |
| `serviceAccount` | Service account for launched pods |
| `imagePullPolicy` | Image pull policy (`Always`, `IfNotPresent`, `Never`) |
| `imagePullSecrets` | Image pull secret names |
| `nodeSelector` | Node selection labels |
| `tolerations` | Pod tolerations |
| `hostAliases` | Host aliases for pods |
| `resources` | What each worker's container is given: `cpu` and `memory` to request, a `gpu` count, and `limits` on `cpu` and `memory` (see below) |
| `labels` | Custom pod labels |
| `annotations` | Custom pod annotations |
| `activeDeadlineSeconds` | Job timeout in seconds |
| `volumes` | Kubernetes volume definitions |
| `volumeMounts` | Volume mounts in container |

`resources` has a shape of its own, rather than a container's `requests`
and `limits`: `cpu` and `memory` are what's requested, `gpu` is a number
of `nvidia.com/gpu` (requested, and limited to the same), and `limits`
holds the limits on `cpu` and `memory`. Each is a Kubernetes quantity:

```bash
coflux pools update mypool \
  --set resources.cpu=500m --set resources.memory=1Gi \
  --set resources.limits.memory=2Gi
```

#### ECS launcher

:::note
The ECS launcher is experimental — the API may change based on feedback.
:::

Launches workers as Amazon ECS tasks, on Fargate by default:

```bash
coflux pools create mypool --type ecs \
  --set cluster=workers \
  --set taskDefinition=myapp-worker \
  --set region=eu-west-2 \
  --set subnets='["subnet-0123", "subnet-4567"]' \
  --set securityGroups=sg-0123 \
  --set engineHost=coflux.example.com \
  --modules myapp.workflows
```

The pool refers to an existing task definition, which is where the image,
CPU and memory, IAM roles and log configuration are set. For each worker,
one task is run from it, with the container's command overridden to the
modules to host and its environment to the worker's connection details.
So the container should run the Coflux worker with the modules left to
the command — an `ENTRYPOINT` of `coflux worker --adapter ...`, say.

Workers connect out to the engine, so a task needs a route to it and
nothing needs to reach the task: a public IP (`assignPublicIp`) in a
public subnet, or a NAT gateway from a private one.

Credentials come from the [secrets](#secrets) named by `credentialsSecrets`:
one for the access key ID, and one for the secret access key.

```bash
coflux secrets set aws-key-id --from-env AWS_ACCESS_KEY_ID --workspaces 'production/*'
coflux secrets set aws-secret-key --from-env AWS_SECRET_ACCESS_KEY --workspaces 'production/*'
coflux pools update mypool \
  --set credentialsSecrets.accessKeyId=aws-key-id \
  --set credentialsSecrets.secretAccessKey=aws-secret-key
```

The key ID is a secret too, so that both parts can be replaced together
when the key is (see [Changing several together](#changing-several-together)).

Without one, credentials come from the engine's surroundings the way the
AWS SDKs look: `AWS_ACCESS_KEY_ID` and friends in its environment, a web
identity token (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`, as EKS
sets for a pod whose service account has a role), its ECS task role, or
its EC2 instance profile.

Either way, `roleArn` names a role to assume with them before ECS is
called, with `roleExternalId` if the role's trust policy asks for one - so a
engine in one account can launch into another, or a pool can be held to a
role that reaches only its cluster:

```bash
coflux pools update mypool \
  --set roleArn=arn:aws:iam::123456789012:role/coflux-launcher \
  --set roleExternalId=coflux-production
```

Whichever identity calls ECS - the role, or the credentials themselves
when there's no role - needs `ecs:RunTask`, `ecs:DescribeTasks` and
`ecs:StopTask` on the cluster, `ecs:DescribeTaskDefinition` unless
`containerName` is set, and `iam:PassRole` for the roles the task
definition names. `logs:GetLogEvents` on the log group is optional: with
it a failed worker carries the tail of its output, and without it the
worker is still reported, with less to go on. Credentials that assume a role need `sts:AssumeRole` on
it, and the role's trust policy has to allow them to.

As a policy, for a cluster `workers` running a task definition `worker`
whose roles are `worker-task` and `worker-execution`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "ecs:RunTask",
      "Resource": "arn:aws:ecs:eu-west-2:123456789012:task-definition/worker:*",
      "Condition": {
        "ArnEquals": {
          "ecs:cluster": "arn:aws:ecs:eu-west-2:123456789012:cluster/workers"
        }
      }
    },
    {
      "Effect": "Allow",
      "Action": ["ecs:DescribeTasks", "ecs:StopTask"],
      "Resource": "arn:aws:ecs:eu-west-2:123456789012:task/workers/*"
    },
    {
      "Effect": "Allow",
      "Action": "ecs:DescribeTaskDefinition",
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": "ecs:DescribeClusters",
      "Resource": "arn:aws:ecs:eu-west-2:123456789012:cluster/workers"
    },
    {
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": [
        "arn:aws:iam::123456789012:role/worker-task",
        "arn:aws:iam::123456789012:role/worker-execution"
      ],
      "Condition": {
        "StringEquals": { "iam:PassedToService": "ecs-tasks.amazonaws.com" }
      }
    },
    {
      "Effect": "Allow",
      "Action": "logs:GetLogEvents",
      "Resource": "arn:aws:logs:eu-west-2:123456789012:log-group:/ecs/worker:log-stream:*"
    }
  ]
}
```

`ecs:DescribeTaskDefinition` can't be held to one task definition, so its
resource is `*`. `ecs:DescribeClusters` is only used by a
[check](#checking-a-pool), to say whether the cluster is there and active,
and a check goes without it if it's refused.

##### Assuming a role with the engine's identity

Some engines have an identity of another kind: they sign tokens of their
own, as an OpenID Connect issuer, which AWS exchanges for a role's
credentials. Each project on Coflux Cloud is one, at its own host, and
the pool dialog in Studio shows the details below for the project and
pool, as does `coflux pools get` (the issuer, audience and subject, under
"Identity"). A pool that names a `roleArn` and no `credentialsSecrets` then has
its role assumed with a token, so there's no key to store or replace:

```bash
coflux pools update mypool \
  --set roleArn=arn:aws:iam::123456789012:role/coflux-launcher
```

The role's account needs an
[identity provider](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html)
for the issuer, whose provider URL is the project's (`https://abc234.cflx.io`,
say), and whose audience is `sts.amazonaws.com`. And the role's trust
policy needs to allow the provider to assume it:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::123456789012:oidc-provider/abc234.cflx.io"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "abc234.cflx.io:aud": "sts.amazonaws.com",
          "abc234.cflx.io:sub": "workspace:production:pool:mypool"
        }
      }
    }
  ]
}
```

A token says which workspace and pool it's for, as its subject
(`workspace:<workspace>:pool:<pool>`), so the condition on it is what
keeps a role to the pools it's meant for: anyone who can configure a pool
in the project can name the role. `StringLike` with a `*` admits several
(`workspace:production/*:pool:*`). Each project is an issuer of its own,
so no other project's tokens are accepted, whatever the condition.

`roleExternalId` isn't used with a token, and a launch with both fails
as `launch_assume_role_failed`: the subject does what an external ID is
for.

ECS doesn't expose container output through its API, so a worker's log
tail is read from CloudWatch instead. That needs the task definition to
use the `awslogs` driver with a stream prefix, and the identity calling
ECS to have `logs:GetLogEvents` on the log group. Where any of that is
missing the worker reports what ECS itself said about the stop, which for
a container that exited is little more than its exit code — so a task
definition without a log configuration is worth giving one.

| Field | Description |
|-------|-------------|
| `cluster` | ECS cluster name or ARN |
| `taskDefinition` | Task definition family, `family:revision`, or ARN |
| `region` | AWS region |
| `containerName` | Container to override (default: the task definition's first) |
| `launchType` | `FARGATE` (default), `EC2`, or `EXTERNAL` |
| `capacityProvider` | Capacity provider to use instead of a launch type (e.g. `FARGATE_SPOT`) |
| `subnets` | Subnet IDs for the task (required on Fargate) |
| `securityGroups` | Security group IDs for the task |
| `assignPublicIp` | Give the task a public IP |
| `platformVersion` | Fargate platform version |
| `credentialsSecrets` | Names of the secrets holding the access key ID (`accessKeyId`) and the secret access key (`secretAccessKey`) |
| `roleArn` | IAM role to assume before calling ECS |
| `roleExternalId` | External ID the role's trust policy expects, if any |
| `endpoint` | ECS API endpoint override (e.g. a VPC endpoint) |

ECS tasks take a while to start. For bursty work, `launchPolicy=demand`
launches a task for each waiting execution at once rather than one at a
time (see [Launch policies](#launch-policies)).

#### Lambda launcher

:::note
The Lambda launcher is experimental — the API may change based on feedback.
:::

Launches workers as AWS Lambda invocations:

```bash
coflux pools create fn --type lambda \
  --set function=coflux-worker \
  --set region=eu-west-2 \
  --set engineHost=coflux.example.com \
  --modules myapp.workflows
```

Each worker is one synchronous invocation of the function. The payload
carries the worker's arguments (the modules to host) and environment (what
it needs to connect back), as `{"args": [...], "env": {...}}`, and the
function runs `coflux worker` with them and returns when it exits. Lambda
has no way to set environment variables per invocation, so the function
has to do this itself: the [reference
handler](https://github.com/bitroot/coflux/tree/main/examples/lambda) is a
few lines of Python, with a Dockerfile for an image built on the AWS
Python base image. Everything else — image, memory, timeout, execution
role, networking — belongs to the function.

A Lambda pool defaults to `launchPolicy=demand`, `maxExecutions=1`,
`idleTimeout=0s`, `maxDuration=15m` and `concurrency=1`: an invocation is
launched for each waiting execution, takes that one, and leaves as soon as
it's done. Once a launch has said what the function's timeout is, the
default `maxDuration` is that, less 30 seconds, if it's shorter. Any of these can be set on the pool instead. `maxWorkers`
defaults to 10 for a demand pool; Lambda's own concurrency limit is shared
by everything in the account, so set it with that in mind.

An invocation can't be stopped from outside. A worker is asked to leave
over its connection like any other, and the function's timeout is the hard
limit. The engine knows when that is, so it doesn't give a worker work in
its last 30 seconds, and caps what it does give it to finish 10 seconds
before the end: an execution with no timeout of its own, or a longer one,
times out cleanly rather than being lost with the invocation. So the
function's timeout has to be at least 60 seconds, which leaves time to
start and to do some work; a function with a shorter one isn't launched.

Workers connect out to the engine, so the function needs a route to it: a
function outside a VPC has one; one inside a VPC needs a NAT gateway.

Credentials work as for ECS: `credentialsSecrets`, or the engine's
surroundings, then `roleArn` if set, or a `roleArn` alone where the engine
[has an identity](#assuming-a-role-with-the-engines-identity). The identity calling Lambda needs
`lambda:InvokeFunction` and `lambda:GetFunctionConfiguration` on the
function. A failed invocation carries the tail of the function's log,
which Lambda returns with the response.

As a policy, for a function `worker` (the second resource covers its
versions and aliases, for a pool that sets `qualifier`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["lambda:InvokeFunction", "lambda:GetFunctionConfiguration"],
      "Resource": [
        "arn:aws:lambda:eu-west-2:123456789012:function:worker",
        "arn:aws:lambda:eu-west-2:123456789012:function:worker:*"
      ]
    }
  ]
}
```

| Field | Description |
|-------|-------------|
| `function` | Function name or ARN |
| `qualifier` | Version or alias to invoke (optional) |
| `region` | AWS region |
| `credentialsSecrets` | Names of the secrets holding AWS credentials (as for ECS) |
| `roleArn` | IAM role to assume before calling Lambda |
| `roleExternalId` | External ID the role's trust policy expects, if any |
| `endpoint` | Lambda API endpoint override (e.g. a VPC endpoint) |

### Common fields

These fields apply to all launcher types:

| Field / Flag | Description |
|--------------|-------------|
| `--modules`, `-m` | Modules to host, comma-separated (see [Modules](#modules)). Leave unset to host everything |
| `--provides` | Features that workers provide (e.g., `gpu:A100`, or `gpu` for [any value](#tags-with-any-value)) |
| `--accepts` | Tags that executions must have to be assigned to this pool |
| `idleTimeout` | How long the pool keeps an idle worker before stopping it, as a duration (e.g. `30s`, `5m`; default: 5s). Worth raising for launchers with slow starts, such as ECS |
| `launchPolicy` | `gradual` (default) or `demand` — see [Launch policies](#launch-policies) |
| `maxWorkers` | The most workers the pool has at once (default: 10 for `demand`, otherwise unlimited) |
| `maxExecutions` | How many executions a worker takes before it's stopped; `1` makes workers single-use (default: unlimited) |
| `maxDuration` | Executions whose timeout is longer than this aren't sent to the pool, as a duration (default: none) |
| `engineHost` | Engine host override for launched workers (formerly `serverHost`, still accepted) |
| `engineSecure` | Use TLS for engine connection (default: yes, unless the host is `localhost`; formerly `serverSecure`, still accepted) |
| `adapter` | Adapter command |
| `concurrency` | Maximum concurrent executions per worker |
| `env` | Environment variables (e.g., `--set env.KEY=VALUE`) |
| `envSecrets` | Environment variables set from secrets (e.g., `--set envSecrets.API_KEY=api-key`) |

A setting that's a map (`env`, `envSecrets`, `credentialsSecrets`, `labels`,
`annotations`, `nodeSelector`, `resources`) is changed a key at a time, and the rest of it
is left as it is:

```bash
coflux pools update mypool --set env.LOG_LEVEL=debug --unset env.OLD_FLAG
coflux pools update mypool --unset env    # all of them
```

When a worker is to be stopped - it has sat idle for `idleTimeout`, or
its pool has been disabled or deleted - the engine asks it to exit over
its own connection, and the worker drains and leaves as it does on
SIGTERM. The launcher is only asked to stop it if the worker isn't
connected, or hasn't gone within 30 seconds; so a worker still leaves
cleanly when the launcher can't be reached, and the launcher still
bounds one that doesn't respond. A worker is reported as stopped once
its launcher confirms it has gone, not once it was asked.

### Launch policies

A pool launches workers when there are executions waiting for it that no
worker can take. How many it launches depends on its `launchPolicy`:

- `gradual` (the default) launches one worker at a time, at most every 10
  seconds, and not while another is still starting. Suited to long-lived
  workers with a high concurrency, where one more worker is usually
  enough.
- `demand` launches enough workers for everything waiting, at once, less
  what workers already starting will take. Suited to workers that start
  quickly, or to bursts of work.

Either way, the pool never has more than `maxWorkers`. A worker that's
[draining](#draining-workers) with work still to finish isn't counted: what
it's running may be waiting on work that only another worker will take. So
while a pool's workers are being replaced, it can have more than `maxWorkers`
until the old ones are done.

A worker that has taken `maxExecutions` executions takes no more, and is
stopped once they finish. With `maxExecutions=1`, each worker runs one
execution; with `launchPolicy=demand` and `idleTimeout=0s` too, a pool
launches a worker per execution and nothing lingers.

### Modules

A pool is chosen for an execution by the execution's module. The pool's
module list is what its workers are started with, so a name means what it
means to a worker: the module itself and, if it's a package, everything
under it. A pool for `myapp` hosts `myapp.workflows` and `myapp.tasks`
alike. There is no pattern syntax.

A pool with no modules hosts everything. Its workers are started with
`--all-modules`, so they host every module in their working directory
regardless of any `worker.modules` a `coflux.toml` there sets.

Where several pools in a workspace cover the same module, one is picked at
random for each launch. To keep work apart, route it with
[`requires` and `provides`](#provides-accepts-and-requires) rather than by
module list.

## Secrets

Anything a pool needs that mustn't be written down — an API key for workers,
a cluster token, cloud credentials — is a _secret_: stored by the engine,
encrypted, and referred to by name. A pool's configuration, `pools get`, and
`pools export` only ever carry the name.

The value is read from stdin, so it never appears on the command line:

```bash
printf '%s' "$OPENAI_API_KEY" | coflux secrets set openai --workspaces 'development/*'
coflux pools update mypool --set envSecrets.OPENAI_API_KEY=openai
```

`--from-env` and `--from-file` read it from an environment variable or a file
instead. `secrets list` shows names, workspaces and versions, never values, and
`secrets delete` removes one.

### Which workspaces a secret applies to

`--workspaces` is required, and takes the same patterns a token's access does:

| Pattern | Selects |
| --- | --- |
| `development` | that workspace, and nothing else |
| `development/*` | the workspaces under `development/` — but not `development` itself |
| `*` | every workspace in the project |

The `*` is not a glob: `development/*` reaches `development/joe` and
`development/joe/feature-1` alike, because it matches a prefix of the name
rather than one level of it. For a workspace *and* everything under it, give
both: `--workspaces 'development,development/*'`.

Several patterns, comma-separated, store the value once for each — so they are
listed, rotated and deleted separately. Patterns follow workspace names, not
what a workspace inherits from: a workspace that inherits results from
`production` doesn't see production's secrets, and `development` never selects
`development-2`.

Where patterns overlap the nearest wins: an exact workspace beats a longer
prefix, which beats a shorter one, which beats `*`.

Setting a secret takes access containing every pattern given, whole — a token
for `development/joe` can't set a secret for `development/*`, because that
would reach workspaces it has no access to. Setting one again replaces its
value and bumps its version; workers already running keep the value they were
launched with. Values are encrypted with a key derived from `COFLUX_SECRET`,
which must be configured for secrets to be used.

A pool that names a secret its workspace can't see is refused when it is
created, updated, or imported.

### Changing several together

A launch reads the current value of each secret its pool names, so secrets
that only work together, like a key's ID and its secret, should change
together. Studio's _Set secrets_ dialog sets several at once (as does the API's
`set_secrets`), and no launch sees some of them changed and not others.

Often nothing needs to change at once. AWS allows two access keys per user,
so a key can be replaced by creating the new one, setting both secrets, and
then deactivating the old key, and a launch works at each step. Where a
change can't overlap like that, such as secrets changing along with a
pool's own settings, disable the pool first and enable it once everything
has changed: nothing is launched while it's disabled (and its workers are
drained).

### Who can read a secret

Reading is bounded by the patterns, not by the access it took to set the
value: a pool launches its workers with the secrets it names, so anyone who
can edit a pool in a workspace can obtain the value of every secret that
applies there. Give a secret no more workspaces than the people who should be
able to read it — a secret set for `*` is readable by everyone in the project.

## Managing pools

```bash
# List pools in a workspace
coflux pools list

# Get pool configuration
coflux pools get mypool

# Update pool configuration
coflux pools update mypool --set image=myorg/myapp:v2

# Check that the pool can launch workers, without launching one
coflux pools check mypool

# View a pool's workers
coflux pools workers mypool

# Watch them in real-time
coflux pools workers mypool --watch

# Drain one worker (no new work; stops once it's finished), and undo that
coflux pools drain mypool <worker-id>
coflux pools undrain mypool <worker-id>

# Disable a pool (drains workers, stops new assignments)
coflux pools disable mypool

# Re-enable a disabled pool
coflux pools enable mypool

# Replace a pool's workers with new ones
coflux pools restart mypool

# List a pool's versions, and put it back to how it was at one
coflux pools versions mypool
coflux pools restore mypool@7

# Delete a pool
coflux pools delete mypool
```

### Rolling out a change

A pool's workers are started with its launcher's settings, its modules, and
what it provides and accepts. When any of those change, the workers it already
has are out of date, so they're replaced: each is drained, taking no more work
and stopping once it has finished what it's running, and new ones are launched
as there's work for them. Moving a pool to a new image is one command:

```bash
coflux pools update mypool --set image=myorg/myapp:v2
```

A change to the rest of a pool (`maxWorkers`, `idleTimeout` and so on) applies
to its workers as they are.

The workers being replaced don't count towards how the pool is doing: one that
fails as it goes (an image that couldn't be pulled, say, which the change put
right) doesn't hold back launching the new ones.

Some changes are made where the pool doesn't say: a new image pushed under the
same tag, a new revision of an ECS task definition that the pool names by its
family, or new code for a Lambda function. The engine can't see those, so say
so with `coflux pools restart`, which replaces the pool's workers the same way.

Either way, register the modules again if what they define has changed
(`coflux manifests register`). `coflux pools workers` shows the version of
the pool each worker was launched from, and `coflux pools get` the version the
pool is at.

### Versions

Each time a pool is saved or deleted is a version of it, and all of them are
kept, with who made each and what it changed. Enabling or disabling a pool
changes none of its settings, so isn't a version, but it's listed too:

```
$ coflux pools versions mypool
Version  When                     By          Change
4        2026-12-05 13:58:11 UTC  user joe    restored from 2: env.RELEASE: 3 → 2, maxWorkers set to 5
3        2026-12-05 13:40:07 UTC  user joe    env.RELEASE: 2 → 3, maxWorkers unset (was 5)
         2026-12-04 18:12:30 UTC  token ci    enabled
         2026-12-04 18:10:02 UTC  token ci    disabled
2        2026-12-04 09:31:45 UTC  token ci    env.LOG_LEVEL set to debug, env.RELEASE: 1 → 2, maxWorkers set to 5
1        2026-11-20 16:05:19 UTC  user joe    created
```

A pool named with a version, as `mypool@2`, is the pool as it was then:
`coflux pools get mypool@2` shows it, and `coflux pools export --only
mypool@2` exports it. That's also what a worker's version in `coflux pools
workers` refers to.

`coflux pools restore mypool@2` puts the pool back to how it was at a version.
It's saved as a new version, so nothing of its history is lost, and going back
on it is another restore. It's a save like any other: the pool has to be valid
as things now stand (the secrets it names still there), its launcher is
[asked first](#when-a-pool-is-saved) whether it could launch it, and its
workers are replaced if what they're started with is different. Whether the
pool is enabled is left as it is.

A deleted pool's versions are kept too, so restoring one makes it again
(enabled, as a new pool would be):

```bash
coflux pools delete mypool
coflux pools restore mypool@4
```

A pool that's managed with `coflux pools import` is put back to what its file
says the next time that's applied, so a restore there is for now, and the file
is what to change for good.

A new pool can be made from another, as that one is or as it was at a version,
with whatever's to be different about it:

```bash
coflux pools create staging --from mypool --set image=myorg/myapp:staging --unset maxWorkers
coflux pools create mypool-old --from mypool@2
```

### Draining workers

A worker that's draining is given no more work, and once it has finished what
it's running, it's asked to stop. The engine drains workers itself when they've
been idle for the pool's `idleTimeout`, have run their `maxExecutions`, or are
about to be ended by their launcher (a Lambda invocation's timeout). Disabling
or deleting a pool drains all of its workers, and stops those that haven't
connected straight away.

`coflux pools drain` drains a single worker, to retire one without affecting
the rest of the pool; the pool launches another if there's work waiting.
`coflux pools undrain` puts it back into service, which is only possible until
it has been asked to stop. A worker in a disabled pool can't be undrained: the
pool drains it again. Nor can one that was drained because its pool was changed,
restarted or deleted, as it was launched from the pool as it no longer is.

### When work isn't being taken

`coflux queue` says what each execution that's ready to run is waiting on.
Where that's a worker, it says why none has taken it, as does the run that
`coflux submit` and `coflux runs inspect` show, beside the step:

| Waiting on | Meaning |
|---|---|
| a worker starting | A pool has launched a worker for it, or is about to |
| pool failing | Every pool that would take it is failing to launch workers. The latest error is shown, and when it's next tried: failures back off, from 5 seconds |
| workers of the pool don't run it | The pool hosts its module, but its workers come up without the target: their code is older than what's registered, or the module isn't in their image. The pool tries again at growing intervals, from 5 seconds, and at once if it's changed or restarted. The rest of its work is unaffected |
| pool at its worker limit | The pool has its `maxWorkers`, and none has room |
| pool disabled | The only pools that would take it are disabled |
| timeout longer than the pool takes | Its timeout is past the pool's `maxDuration` |
| no pool provides what it requires | Pools host its module, but none meets its `requires` |
| no pool or worker hosts it | No pool covers its module, and no worker hosting it is connected |
| a worker with room | Workers started by hand host it, and all are busy |

A pool that's failing says so in `coflux pools list` and `coflux pools get`,
and `coflux pools workers mypool <worker-id>` shows what a failed worker
printed. Changing or enabling a pool tries it again at once, rather than
leaving it to wait out its backoff.

### Checking a pool

`coflux pools check` asks the engine to find out whether a pool could launch a
worker, without launching one. The engine resolves the pool's secrets, and asks
its launcher what it can without starting anything:

| Launcher | Checks |
|----------|--------|
| `process` | The directory exists, and the engine's CLI can be run |
| `docker` | The Docker host is reachable, has the image (a launch doesn't pull it), and the image has an entrypoint |
| `kubernetes` | The job is created as a dry run, which the cluster checks as it would a real one, permissions and admission included |
| `ecs` | The credentials work, the task definition and its container exist, the cluster is active, and the pool has subnets if the task definition uses `awsvpc` networking. A pool that names its container needn't be allowed to describe the task definition (a launch doesn't), and nor need any pool to describe the cluster |
| `lambda` | The credentials work, the function exists and hasn't failed, and its timeout is long enough for a worker. One that's inactive from not having been invoked for a while is fine: an invocation wakes it |

A check that fails says why with the error a launch would have failed with,
and the command exits with an error. It also warns of a pool that's disabled,
and of one whose workers run elsewhere (ECS, Lambda, Kubernetes) but would
connect to the engine at `localhost`.

#### When a pool is saved

The engine makes the same check itself before a save that would have a pool
launch something else: a new pool, one that's enabled, or a change to what its
workers are started with (see [Rolling out a change](#rolling-out-a-change)).
If the launcher says the pool wouldn't launch, the save is refused and nothing
is changed, so a pool's working workers aren't taken out of service for ones
that can't be launched:

```
$ coflux pools update mypool --set image=myorg/myapp:v3
pool 'mypool' wouldn't launch: launch_image_not_found
  No such image: myorg/myapp:v3
Nothing was changed. Use --no-check to save it anyway.
```

`--no-check` (on `pools create`, `update`, `enable`, `restore` and `import`) saves it
without asking, for a pool that's set up before what it launches is there. A
disabled pool isn't checked until it's enabled, and an import is refused as a
whole if any of its pools wouldn't launch.

A launcher that can't be asked (it can't be reached, or is throttling) doesn't
hold a save up: the pool is saved, with a warning that it wasn't checked. Nor
does a check see everything a launch can fail at: an image a cluster can't
pull, or a worker that starts and then can't connect, is only found by
launching.

### Exporting and importing

Pool configurations can be exported to TOML and imported back, making it easy to replicate setups across environments or manage configurations declaratively:

```bash
# Export all pools
coflux pools export -o pools.toml

# Export specific pools
coflux pools export --only mypool --only gpu-pool -o pools.toml

# Import pools
coflux pools import pools.toml
```

Pools refer to secrets by name, so an export never contains a value. Import it
somewhere else and the same secrets must exist there, or the import is refused
with the names that are missing.

## Provides, accepts, and requires

Workers can declare features they _provide_, and targets can _require_ specific features. This allows routing executions to appropriate workers — for example, GPU-intensive tasks to GPU-equipped workers.

On the worker side, configure `provides` on the pool:

```bash
coflux pools create gpu-pool --type docker \
  --set image=myorg/gpu-worker:latest \
  --provides gpu:A100 \
  --modules myapp.workflows
```

On the task side, specify `requires` in the decorator:

```python
@cf.task(requires={"gpu": "A100"})
def train_model(data): ...
```

The `requires` parameter accepts a dictionary where keys are feature names and values can be a specific value (`"A100"`), a list of acceptable values (`["A100", "H100"]`), or `True` to require the feature with any value.

Setting `requires` on a `@workflow` applies to the entire run — child tasks are automatically routed to matching workers unless explicitly overridden per-task. A task can drop a requirement it would inherit by setting it to `False` (e.g., `requires={"gpu": False}`).

### Tags with any value

A feature can be given without a value — a bare `gpu` on the command line, or `gpu = true` in a pools file. What that means depends on where it's given:

| Given in | Meaning |
|---|---|
| `requires` (`True`) | Needs the feature, with any value: met by a pool providing `gpu:A100`, `gpu:H100` or a bare `gpu`. |
| `provides` | Has the feature, without saying which: meets only a requirement for any value, not `gpu:A100`. |
| `accepts` | Takes any work that requires the feature, whatever value it asks for. |

A task that requires any value of a feature is also taken by a pool that accepts particular values of it — a task that needs some GPU can run on a pool that accepts `gpu:A100`.

### Accepts tags

Pools can also declare what they _accept_. When a pool defines `accepts` tags, only executions whose `requires` tags match will be assigned to it. This prevents general work from being scheduled to specialised workers:

```bash
coflux pools create gpu-pool --type docker \
  --set image=myorg/gpu-worker:latest \
  --accepts gpu:A100,gpu:H100 \
  --modules myapp.workflows
```

In this example, only tasks that require `gpu:A100` or `gpu:H100` will be assigned to `gpu-pool`. Tasks without a matching `requires` tag will not be sent to this pool, even if there are idle workers.
