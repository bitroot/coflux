## 0.13.0

Enhancements:

- Rewrites the server in TypeScript, as the engine. It speaks the same worker protocol, HTTP API and topics, and is published as a single executable for Linux and macOS as well as a Docker image.
- Migrates a data directory from an earlier version the first time it starts on it, leaving the old files in place (see "Upgrading from 0.12" in the engine configuration docs).
- Archives settled runs once a project's database passes `COFLUX_ARCHIVE_THRESHOLD` (6 GB by default), in place of epochs. Archived runs are still served.
- Keeps logs and metrics for 30 days (`COFLUX_TELEMETRY_RETENTION_DAYS`).
- Adds a Lambda launcher (`lambda`).
- Adds pool launch policies and limits: `launchPolicy`, `maxWorkers`, `maxExecutions` and `maxDuration`.
- Adds role assumption to the ECS launcher (`roleArn`, `roleExternalId`), and the tail of a failed ECS worker's logs.
- Adds `get_pool_versions`, for a pool's versions, newest first and a page at a time: each with the pool as it then was, who made it and when, how it came about (`created`, `updated`, `deleted` or `restored`), what it changed from the one before, and each time the pool was enabled or disabled while at it (`states`). Enabling or disabling a pool isn't a version of it, as it changes none of its settings. A deleted pool's are kept.
- Takes `from` in `create_pool`, for a pool made from another (`{poolName}`), as it is or as it was at a version (`version`), with its `pool` as changes to that, applied as `update_pool` applies them.
- Adds `restore_pool`, which puts a pool back to how it was at a version, as a new version, saved as any other is: checked by its launcher, with its workers replaced if what they're started with differs. A deleted pool is made again.
- Checks a pool before a save that would have it launch something else (`create_pool`, `enable_pool`, and `update_pool` or `update_pools` where they change what its workers are started with), and refuses the save if its launcher says it wouldn't launch (`422 check_failed`, with each pool's error), leaving it and its workers as they were. `check: false` saves it regardless. A pool whose launcher couldn't be asked is saved, and the reply (`200`) says so in `warnings`.
- Adds pool checks (`check_pool`): the pool's launcher is asked whether it could launch a worker, without launching one, and says why not with the error a launch would have. A Kubernetes pool's job is created as a dry run. A host answers a check as a `check` need, from `prefetch`.
- Keeps what the Kubernetes API server said about a launch it refused, as the failure's detail.
- Asks a worker to stop over its own connection before asking its launcher.
- Holds a pool back briefly when a launch is throttled, rather than counting it as a failure.
- Adds project holds (`COFLUX_HOLD`): running work finishes, nothing new starts, and new runs are refused with `403 held`.
- Adds project limits (`COFLUX_MAX_RUN_STEPS`, `COFLUX_MAX_WORKERS`, `COFLUX_MAX_QUEUED`), refusing what's past one with `limit_exceeded`.
- Records who started each worker session (`createdBy` in the sessions topic).
- Says which launcher types pools can be made with (`launcherTypes`, from `discover`).
- Holds off launching for a target that a pool's workers come up without (code older than the manifest, or a module that isn't in the image), for longer each time, rather than launching another every ten seconds. The queue says so, as `undeclared`.
- Replaces a pool's workers when what they're started with changes (its launcher, modules, provides or accepts): each is drained, so it's given nothing more and stopped once it's done, and others are launched as there's work. `restart_pool` does the same for a change made where the pool doesn't say. A draining worker with work to finish doesn't count towards its pool's `maxWorkers`, so that what it's waiting on can be launched for. A pool's topics give its `version`, and each worker's the `poolVersion` it was launched from.
- Tries a pool again at once when it's changed or enabled, rather than leaving it to wait out the failures it was backing off from.
- Says why no worker has taken an execution that's ready, as a `workers` entry in what the queue topic says it's waiting on: a `reason` (`starting`, `failing`, `full`, `busy`, `disabled`, `too_long`, `requires` or `none`), the `pools` it's about, and for one that's failing its latest `error` and when it's next tried (`retryAt`). A pool's topics say the same of a pool that's failing (`failing`).
- Assumes an ECS or Lambda pool's role with a token, where the host signs them as an OpenID Connect issuer and the pool names no credentials. The token's subject is the pool's workspace and name (`workspace:<workspace>:pool:<pool>`), and `discover` says where the issuer is (`identityIssuer`).
- Lets a host refuse a pool's `endpoint` (`launcherEndpoints` in its config), for one that shouldn't make requests of wherever a pool says. A pool with one can't then be saved (`unsupported`), and one that already has one isn't launched for (`launch_endpoint_unsupported`). `discover` says whether one may be set (`launcherEndpoints`).
- Lets a host tell, from the engine's config alone, that a token wouldn't be let in (`plausibleToken`, with `studioKeyId` for the key a Studio token names), so that it can refuse a request without starting the project's engine.
- Signs a session's token, where the engine has a secret (`COFLUX_SECRET`), so that one that's made up, or another project's, is among those a host can tell.
- Drops the hash of a session's secret once the session is over.
- Says where an execution ran (`session`, in the run topic's execution detail): the session it was given to and who asked for that, and for a pool's worker, the pool and the worker. It's kept once the session and the worker have gone.
- Says whether each session has ever connected (`activated` in the sessions topic), which tells a launched worker that hasn't yet from one that has gone.
- Adds a topic of a workspace's executions by hour (`workspaces/<id>/executions`).
- Adds a topic of a workspace's most recent runs, across its workflows (`workspaces/<id>/runs`).
- Lists a workspace's recent inputs in its inputs topic (`workspaces/<id>/inputs`), besides those being waited on: the ones that have been answered, and the unanswered ones that nothing is waiting on. Each entry says which with `active` and `response`.
- Closes a topic connection once its token expires or is revoked.

Changes:

- Takes a run's outcome, in the workflow and runs topics, from the last attempt at its first step, so that re-running it replaces the outcome it had.
- Asks an input afresh in a workspace whose base has asked it and not had an answer. An answer given in the base is still inherited.
- Renames duration fields to carry their unit, all in milliseconds: `delayMs`, `timeoutMs`, `maxAgeMs`, `backoffMinMs`, `backoffMaxMs` and `idleTimeoutMs`.
- Chooses a project by its host alone. The `X-Project` header and `?project=` parameter are no longer read.
- Follows logs and metrics over a WebSocket rather than server-sent events. `coflux logs --follow` from an earlier CLI doesn't work against this engine.
- Renames the pool fields `serverHost` and `serverSecure` to `engineHost` and `engineSecure`. The old names are still accepted.
- Renames `stop_worker` and `resume_worker` to `drain_worker` and `undrain_worker`, which is what they do. The old names are still accepted. Either can name the worker's pool (`poolName`), which it then has to be in, and a worker that has already been asked to stop can't be undrained (`409 stopping`), nor one that's been replaced, restarted or had its pool deleted (`409 retired`).
- Sets secrets for workspace patterns (`workspaces`, replacing `scope`), the nearest pattern winning. Setting one needs access to every pattern given.
- Sets several secrets in one request (`set_secrets`, replacing `set_secret`), so that values that change together, such as a key's ID and its secret, are never seen half changed.
- Names a pool's AWS credentials as a secret for each part (`credentialsSecrets`, with `accessKeyId` and `secretAccessKey`), replacing `credentialsSecret` and its JSON value. A pool still saved with that isn't launched for (`launch_credentials_unsupported`).
- Refuses a Kubernetes pool's `resources` that have anything but `cpu`, `memory`, `gpu` and `limits` (of `cpu` and `memory`), which were taken before and then left out of the pod: `requests`, for one.
- Refuses a Kubernetes pool's `namespace` that isn't a namespace's name (lowercase letters, digits and hyphens, at most 63), which was put into the API's paths as it was.
- Changes a pool's `labels`, `annotations`, `nodeSelector` and `resources` a key at a time in `update_pool`, as its `env` is: a key that's given is set, or unset with `null`, and the rest are left. A patch used to replace each whole.
- Gives workspace patterns one meaning everywhere: `name`, `name/*` (at any depth), or `*`.
- Checks requests before acting on them, refusing a missing or wrongly typed field with `400 bad_request`.
- Limits request bodies to 16 MiB, and closes a topic connection that falls more than 8 MiB behind.
- Limits a message from a worker to 16 MiB, and from any other WebSocket client to 64 KiB, closing the connection of one that sends more.
- Refuses a worker whose session isn't valid before its connection is opened (`401 session_invalid`), rather than opening it and then closing it.
- Refuses to start on a data directory that another engine is using (it holds a lock on `engine.lock`). One engine has to stop before another starts in its place.
- Gives a workflow submitted from another its `timeout` and `recurrent`, which were dropped.
- Abandons an execution, to be retried as its options say, that a worker doesn't report once it's reconnected: one lost along with its last connection, which used to keep its slot.
- Answers a worker's `sync` once everything the worker sent before it has been handled, so that the worker knows what it needn't send again.
- Takes a key with a worker's `submit` and `catalog_publish`, and answers one that it's already had with the execution or version it made then, so that a worker that lost its connection before the answer can ask again.
- Restricts a project id to one label of a hostname.
- Requires a run's topics, and `cancel_execution`, to name a workspace the run belongs to.
- Refuses input schema patterns that can take exponential time to match.
- Keeps the engine's `COFLUX_*` variables from process-launched workers, and removes Docker-launched containers once they've exited.
- Finds a process-launched worker that the engine stopped as it shut down to have been stopped, once it starts again, rather than lost (`process_lost`).
- Gives a launched worker no work until its launch is confirmed.
- Sets a pool worker's `stoppedAt` when its launcher confirms it has gone, and adds `stoppingAt` and `stopError`.
- Sends a browser that opens the engine's root to Studio.
- Gives the engine's version in a `version_mismatch` error as `engine`, as well as `server`.
- Refuses a pool's launcher type for what's wrong with it, at `launcher.type`: `required`, `unknown_value`, or `unsupported` for a type the engine isn't configured to launch with, rather than `invalid` at `launcher`.
- Checks a pool patch against the launcher it leaves, so every setting of a launcher's type can be patched, and a required one can't be unset. A setting that isn't one of the type's is refused (`unknown_field`) rather than dropped.
- Shows what a pool worker's launcher says it's waiting on, as `detail` in the pool topic: a Kubernetes pod that can't be scheduled or is creating its container, or an ECS task that's provisioning. An evicted Kubernetes pod fails as `pod_evicted`.
- Fails a pool worker that never connects (`not_connected`) or goes before saying what it can run (`disconnected`), backing its pool off, rather than showing it as stopped.
- Stops a disabled or deleted pool's workers once they're idle, and those that haven't connected straight away. A deleted pool's workers are given no more work.
- Takes `true` as a tag's value to mean any value, rather than the string `"true"`. Required, it's met by the key with whatever value; provided, it meets only a requirement for any value; accepted, it takes work that requires the key with whatever value. Work that requires any value is taken by a pool that accepts particular ones. `false` drops a requirement, as an empty list does. A lone `"true"` in data from 0.12 becomes `true`.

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
