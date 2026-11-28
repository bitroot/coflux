## 0.13.0

Enhancements:

- The server is rewritten in TypeScript, replacing the Elixir implementation, and is now called the engine. It speaks the same worker protocol, HTTP API and topics. It's published as a single executable for Linux and macOS, which `coflux engine` downloads and runs without Docker, as well as the Docker image.
- A data directory from an earlier version is migrated the first time the engine starts on it, project by project, before it's served: workspaces, manifests and pools, with the history of changes to them, service tokens, secrets, the catalog, run history (from every epoch), and logs and metrics within the retention period. Cached results keep being found. The old files are left as they were, so 0.12 can still be started on them, though without anything done since on the engine; once satisfied, delete them (`orchestration.sqlite`, `admin.sqlite`, `logs.sqlite`, `metrics.sqlite`, and the `orchestration/`, `logs/` and `metrics/` directories). A large project can take a while, during which the engine doesn't accept connections. Work in progress carries on: executions that hadn't started are queued again, still waiting on whatever they were waiting on, and ones a worker had are abandoned once their session times out, and retried if their step allows. Executions that 0.12 left unfinished in an older epoch, where it no longer scheduled them, are marked as abandoned. Workers that the old server launched for pools aren't managed by the engine, so stop any that are still running.
- Settled runs are archived rather than rotated into epochs. Once a project's database grows past `COFLUX_ARCHIVE_THRESHOLD` (6 GB by default), its oldest settled runs move to the data directory's `archive/`, and are still served from there. Re-running a step of an archived run brings the run back.
- Logs and metrics are kept for 30 days, or as `COFLUX_TELEMETRY_RETENTION_DAYS` says (`0` keeps them indefinitely).
- An open topic connection is closed once its token expires or is revoked.
- Adds a topic of a workspace's executions over the last 31 days, counted by the hour they were assigned to a worker in (`workspaces/<id>/executions`), which Studio charts on the project's dashboard.
- Adds a Lambda launcher (`lambda`). Each worker is a synchronous invocation of a function, which runs `coflux worker` with the arguments and environment carried in the payload. An invocation can't be stopped, so the engine treats the function's timeout as the worker's expiry: it stops giving the worker work in its last 30 seconds, and caps an execution's timeout to finish before then. A function's timeout has to be at least 60 seconds, and a Lambda pool that doesn't set `maxDuration` takes it from the function.
- Adds pool launch policies. `launchPolicy=demand` launches a worker for each waiting execution at once (less what workers already starting will take), rather than one at a time. `maxWorkers` caps a pool's workers, `maxExecutions` stops a worker after it has taken that many executions, and `maxDuration` keeps executions with a longer timeout off the pool. Lambda pools default to launching on demand, single-use workers.
- A launch that's throttled holds its pool back for a few seconds, rather than counting as a failure towards the pool's backoff. Throttling that persists doubles the hold, up to the backoff's maximum. Launches that fail in the same pass count as one failure towards the backoff, rather than one each, so a brief error during a burst doesn't hold a pool back for minutes.

- A worker launched on ECS that fails now carries the tail of its log stream, read from CloudWatch, the way the Docker, Kubernetes and process launchers already carry the container's own output. It needs the task definition to use the `awslogs` driver and the launcher's identity to have `logs:GetLogEvents`; without either, the worker reports what ECS said about the stop — now including the container's own reason and exit code rather than only the task-level message, which for a container exit says nothing but that it exited.
- The ECS launcher can assume an IAM role (`roleArn`, with `roleExternalId` where the trust policy asks for one) with whatever credentials it finds, so an engine in one account can launch into another. The search of the engine's surroundings now includes a web identity token (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`, as EKS sets for a pod whose service account has a role). Credentials issued by STS are cached until shortly before they expire.
- A worker that is to be stopped is asked to exit over its own connection (a `stop` command, which a CLI of this version acts on), and its launcher is only asked to stop it if it isn't connected or hasn't gone within 30 seconds. So a worker leaves cleanly even when the launcher can't be reached — with expired credentials, say — and the launcher still bounds a worker that doesn't respond.
- A project can be put on hold, with a reason. While it is, what's running finishes and the steps it submits wait, but nothing is given to a worker, pools launch nothing, and `submit_workflow` and `rerun_step` are refused with `403 held` and the reason. Everything can still be read. `discover` gives the hold, and a waiting execution in the queue topic lists it among what it's waiting for (`{"type": "hold", "reason": …}`). `COFLUX_HOLD=<reason>` holds every project the engine serves, to let it drain before it's stopped, say.
- A project can be given limits: the most steps a run may have (`COFLUX_MAX_RUN_STEPS`), the most workers connected at once (`COFLUX_MAX_WORKERS`), and the most executions waiting for a worker (`COFLUX_MAX_QUEUED`). None is set by default. What would go past one is refused with `limit_exceeded`, naming the limit and what it is: `429` for a run submitted over the API, an error to an execution submitting a step, and a closed connection for a worker (unless it has work running, which it's always let back to).
- A worker's session records who asked for it (a Studio user, or a service token), and the sessions topic gives it as `createdBy`. It's null for a session the engine opened for a pool's worker, and for one asked for with no principal (the super token, or with authentication off).

Changes:

- Requests are checked before they're acted on: a missing or wrongly typed field is refused with `400 bad_request`, naming the field, and `register_manifests` checks each target's definition.
- A project id is one label of a hostname: lowercase letters and digits, with `-` or `_` inside, up to 63 characters. A project is only created by a request that a new project would let in.
- A run's topics, and `cancel_execution`, need the run to belong to the workspace named (or one it inherits from), and the token to cover the run's own workspace.
- Request bodies are limited to 16 MiB, and a topic connection that falls more than 8 MiB behind is closed.
- An input's schema can't use patterns that may take exponential time to match: a repeated group that itself repeats or has alternatives, or a backreference.
- Workers started by the process launcher don't inherit the engine's `COFLUX_*` environment variables, and containers started by the Docker launcher are removed once they've exited.
- A launched worker isn't given work until its launch has been confirmed, even if it connects first.
- A project is chosen by its host alone: a subdomain under `COFLUX_PUBLIC_HOST`, or the project set by `COFLUX_PROJECT` on any host. The `X-Project` header and `?project=` parameter are no longer read, as a Studio token is issued for a host, and a project named apart from its host would accept another project's tokens.
- The pool launcher fields `serverHost` and `serverSecure` are `engineHost` and `engineSecure`. The old names are still accepted when a pool is set, and pools stored with them are read as before, but only the new names are given back.
- A `version_mismatch` error gives the engine's version as `engine`, as well as `server` for older CLIs.
- A browser opening the engine's root is sent to Studio (`COFLUX_STUDIO_URL`), which finds the user's project by the engine's host.
- Durations carry their unit in their name, and are milliseconds everywhere the API and the database speak them. `delay` is `delayMs`, `timeout` is `timeoutMs`, `maxAge` is `maxAgeMs`, `backoffMin`/`backoffMax` are `backoffMinMs`/`backoffMaxMs` — on `submit_workflow`, on `register_manifests`, and in the topics that report them. The worker protocol matches, so `max_age`, `backoff_min` and `backoff_max` gain the `_ms` the adapter already sent them with. Database columns are renamed to match; no values change.
- The pool `idleTimeout` field, added earlier in this release and never published, is `idleTimeoutMs` on the API and is milliseconds rather than seconds. Its default is unchanged at 5 seconds. (The CLI still writes it as `idleTimeout`, taking a duration.)
- In the pool topic, a worker's `stoppedAt` is set when its launcher confirms it has gone, having been asked to stop, rather than when the launcher accepted the request — a task that is still stopping is no longer shown as stopped. `stoppingAt` is when the worker was first asked (over its connection or through the launcher), and `stopError` is how the latest attempt went.
- Workspace patterns mean one thing everywhere now. A pattern selects a workspace (`development`), the workspaces under it (`development/*`, at any depth, but not `development` itself), or all of them (`*`) — the rule tokens already used, now used for a secret's workspaces too, where a bare name previously selected everything beneath it as well. Patterns that name nothing are rejected.
- Setting a secret takes access containing every pattern given, whole, rather than access to any one workspace the pattern reaches — so a token for `staging` can no longer set a secret reaching `staging/feature-1`.
- Secrets are set for one or more workspace patterns (`workspaces` on `set_secret` and `delete_secret`, replacing `scope`), stored once per pattern. Where patterns overlap, the nearest wins: an exact workspace, then a longer prefix, then a shorter one, then `*`.
- A run's logs and metrics are followed over a WebSocket rather than as server-sent events: `GET /logs?run=…` or `GET /metrics?run=…` as an upgrade, with the token as a `bearer.` subprotocol, as for topics. The engine sends the run's history a page at a time (`[0, entries, more]`, the next when the client sends `next`), and whatever arrives after the socket opened as it arrives (`[1, entries]`). As with a topic connection, it's closed once its token expires or is revoked. `Accept: text/event-stream` is no longer answered with a stream, so `coflux logs --follow` from an earlier CLI doesn't work against this engine.

## 0.12.0

Enhancements:

- Adds streams — ordered sequences of values that one execution produces and others consume as they're produced. Items are stored as they arrive, so a stream can be read by several consumers, more than once, and after the producer has finished. Supports credit-based backpressure (`buffer`), idle timeouts, and strided views (`slice`/`partition`).
- Streams belong to the step that produces them: a producer that suspends leaves its streams paused, and the execution that resumes the step continues them.
- Supports consumers suspending while iterating a stream, holding the successor until the stream reaches the awaited item (or closes). The producer's idle countdown is paused while every consumer is waiting on it.
- Adds checkpoints — named values scoped to a step within a workspace, carried across retries, suspensions, recurrences and re-runs. Reads fall back through the workspace's bases; writes stay in the writing workspace. History is compacted to the effective state at epoch rotation.
- Exposes the dependencies that a queued or suspended execution is waiting on (executions, inputs, stream items) from the run and queue topics.
- Supports HTTP range requests on the blob endpoint.
- Adds an API endpoint for creating an asset from uploaded blobs (used by Studio's run dialog).
- Validates the shape of worker messages before they reach the orchestration process.

Fixes:

- Fixes a path traversal issue in the built-in blob store.
- Fixes request body handling for large bodies and malformed JSON in the API, logs and metrics endpoints.
- Fixes inputs staying active after their execution was retried, and the modules topic's active-run tracking.

## 0.11.0

Enhancements:

- Adds support for tasks requesting structured inputs from users.
- Adds a generalised `select` operation for waiting for results, with support for specifying multiple handles, and optional cancellation of the other items.

## 0.10.0

Enhancements:

- Adds support for storing metrics and their definitions.
- Adds support for execution timeouts on tasks and workflows.
- Adds `suspend` flag to `get_result` for non-suspending result polling.
- Adds experimental Kubernetes launcher for launching workers as Kubernetes jobs.
- Adds support for run-level memoisation (`memo` on workflows sets default for all steps).
- Adds `accepts` tags on pools/workers, restricting which executions can be assigned.
- Workflow `requires` tags now apply to the entire run (merged with step-level tags).
- Adds support for disabling and re-enabling pools (disabled pools drain workers).
- Prevents concurrent executions of the same step; re-running cancels in-progress execution.
- Recurrent targets now only recur when the result is `None`.
- Adds support for exporting and importing pool configurations.
- Adds support for overriding workflow options (`requires`, `memo`, `delay`, `retries`) at submission time.
- Adds support for specifying project via header (in addition to subdomain/server config).
- Tracks total execution count on sessions and workers.
- Updates modules topic to track in-progress workflow runs.

## 0.9.0

Enhancements:

- Adds authentication to worker connections and blob/log endpoints.
- Adds support for project-level tokens and Studio authentication.
- Introduces epochs for managing data retention.
- Supports conditional retries on tasks.
- Supports cancelling executions across workspaces.
- Returns API version in the discover endpoint for client compatibility validation.
- Automatically stops idle orchestration servers to reduce resource usage.
- Workspaces are auto-created on first worker connection.

Fixes:

- Fixes idempotency key handling for duplicate run submissions.
- Fixes manifest hashing for consistent change detection.
- Fixes result delivery for suspended executions.
- Makes argument waiting recursive for deeply nested dependencies.

Changes:

- Removes the bundled frontend (use Coflux Studio instead).
- Replaces sensors and checkpoints with recurrent targets.
- Renames 'spaces' back to 'workspaces'.
- Removes namespaces in favour of a simplified project model.
- Reworks ID generation for shorter, URL-friendly identifiers.

## 0.8.1

Enhancements:

- Improvements to asset dialog, including supporting markdown/PDF previews.
- Improvements to group selection UI.
- Added support for validating expected API version.

Changes:

- Reverses prioritisation of execution (oldest first).

## 0.8.0

Enhancements:

- Modernises the UI.
- Updates implementation of suspense to be managed by the server.
- Reworks assets so that listings are managed by the server, and improves UI integration.
- Removes the need to JSON-encode run arguments.

Fixes:

- Switching a workflow to a sensor and vice versa.

Changes:

- Renames 'agents' to 'workers'.
- Renamed 'workspaces' (previously 'environments') to 'spaces'.

## 0.7.0

Enhancements:

- Adds support for steps to be associated with 'groups'.

Changes:

- Renames 'environments' to 'spaces'.
- Renames 'repositories' to 'modules'.

## 0.6.1

Enhancements:

- Adds further support for the experimental (and undocumented) 'pools' functionality.

Fixes:

- Handling saving blobs when the data directory is on a different device to the temporary directory (e.g., when mounting the data directory as a Docker volume).

## 0.6.0

Enhancements:

- Introduces the concept of 'spawned' runs.
- Improved sensor observability.
- Adds a search box to the UI for jumping to a workflow/task/etc.
- Instructions for workflow/sensor specified during registration are shown in the 'run' dialog.
- Repositories can be 'archived' (hidden from the sidebar until they're re-registered).
- Sorts the list of targets in the sidebar alphabetically.
- Indicates when steps in the graph are 'stale'.
- Shows caching information in the step detail panel.

## 0.5.0

Enhancements:

- Displays assets as nodes in the graph view of the UI.
- Handles updated serialisation approach.
- Adds project settings dialog to UI (supports configuring blob stores).
- Supports fetching blobs from S3 blob store in UI.

## 0.4.0

Enhancements:

- Separates registration of manifests from initialisation of agent sessions.
- Adds support for pausing an environment (no new executions will be assigned until unpaused).
- Adds support for executions to 'suspend'.
- Adds experimental support for previewing the contents of directory assets in the UI.
- Adds an initial experimental implementation for 'pools'.

## 0.3.0

Enhancements:

- Re-works environments so that results can be shared across environments, based on a hierarchy.

## 0.2.5

Fixes:

- Upgrades and pins versions of the base images used in the Docker image.

## 0.2.4

Fixes:

- Handling (file-based) repositories containing slashes in the frontend.

## 0.2.3

Fixes:

- Creating Git tag as part of the release.

## 0.2.2

Fixes:

- Handling of 'wait' arguments that aren't present (e.g., because they have default values).

## 0.2.1

Enhancements:

- Updated graph rendering in web UI, using elkjs.

Fixes:

- Reliable cancellation of recurrent (i.e., sensor) runs.
- Rendering of sensor runs page in web UI.

## 0.2.0

Enhancements:

- Supports persisting and restorig assets (files or directories) within tasks, and previewing these in the web UI.
- Supports explicitly waiting for executions in specific parameters before starting a task.

## 0.1.1

Enhancements:

- Supports configuring the data directory from an environment variable.

## 0.1.0

First public release.
