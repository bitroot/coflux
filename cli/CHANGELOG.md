## 0.13.0

Enhancements:

- Adds `--type ecs` and `--type lambda` to `pools create` and `pools update`.
- Adds the `launchPolicy`, `maxWorkers`, `maxExecutions`, `maxDuration` and `idleTimeout` pool fields.
- Adds `secrets set`, `secrets list` and `secrets delete`. Pools refer to secrets by name, so `pools export` no longer needs `--include-secrets`.
- Adds `runs list`, for the runs most recently started in a workspace (`--module` and `--status` to filter).
- Stops a worker when the engine asks it to, draining first.
- Shows who started each session in `sessions list`.
- Shows a project that's on hold in `coflux queue`.
- Says why no worker has taken an execution that's ready, in `coflux queue`: that one is starting, that its pool is failing (and when it's next tried), disabled or full, that the pool's workers don't run it, or that nothing hosts it. The column is now "Waiting on".
- Says the same beside a step that's waiting for a worker in the run that `submit`, `runs inspect` and `runs rerun` show.
- Shows a pool whose launches are failing as such in `pools list`, and how in `pools get`.
- Shows the identity an ECS or Lambda pool's role is assumed with (the issuer, audience and subject for its trust policy) in `pools get`, on an engine that signs tokens.
- Adds `--all` to `inputs list`, for a workspace's recent inputs that aren't pending.
- Adds `pools check`, which asks a pool's launcher whether it could launch a worker, without launching one, and exits with an error if it couldn't.
- Says when the engine refuses to save a pool because it wouldn't launch, on `pools create`, `update`, `enable`, `restore` and `import`, with what its launcher said. `--no-check` saves it anyway.
- Adds `pools drain` and `pools undrain`, for one of a pool's workers.
- Shows whether each pool is disabled in `pools list` and `pools get`.
- Adds `pools versions`, which lists a pool's versions with who made each and what it changed, and `pools restore <name>@<version>`, which puts a pool back to how it was at one (and makes a deleted pool again). `pools get` and `pools export --only` take `<name>@<version>` for a pool as it was.
- Adds `--from` to `pools create`, for a pool made from another, as it is or as it was at a version (`--from mypool@7`), with `--set` and `--unset` for what's to be different.
- Adds `pools restart`, which replaces a pool's workers, for a change made where the pool doesn't say (a new image under the same tag, a task definition's new revision, a function's new code).
- Shows the version of its pool each worker was launched from in `pools workers`, the pool's own in `pools get`, and a worker that's draining as such.

Changes:

- Renames `coflux server` to `coflux engine`, with `[server]` becoming `[engine]` in `coflux.toml` and `COFLUX_SERVER_*` becoming `COFLUX_ENGINE_*`. The old names still work, with a warning.
- Runs the engine without Docker, downloading the executable for the CLI's version. `--docker` (or `--image`) runs it in Docker, and `--binary` runs a given executable.
- Addresses a project by its host alone. `--project`, and `project` in `coflux.toml`, are removed.
- Takes durations as durations: `submit --delay 30s`, and `flush_interval = "500ms"` in `coflux.toml`. A bare number is no longer accepted.
- Follows the engine's renamed duration fields. A CLI of this version needs an engine of this version.
- Renames `pools launches` to `pools workers`. The old name still works, with a warning.
- Renames the pool fields `serverHost` and `serverSecure` to `engineHost` and `engineSecure`. The old names are still accepted.
- Keeps a login for each Studio, and sends a device token only to the Studio that gave it. `logout` has Studio revoke the token (`--all` for every Studio). An existing login is kept.
- Finds the team from the host when authenticating through Studio, where just one of your teams has a project there.
- Says why when something's refused: Studio's reason for not giving a token, how to authenticate when a request is `unauthorized` with no token sent, and the details of an engine error such as `limit_exceeded`.
- Leaves up to five minutes between attempts when the engine refuses a worker's connection.
- Waits for a batch of logs or metrics that's being sent when a worker stops.
- Orders what `coflux logs` prints by time.
- Sends a bare tag (`--provides gpu`, `--requires gpu`) as any value (`true`) rather than the value `"true"`, and takes `gpu = true` in a pools file to mean the same. An entry of `provides` or `accepts` in `coflux.toml` can give several values, separated by commas (`"gpu:A100,H100"`). On the command line a comma separates tags, so the key is repeated (`--provides gpu:A100,gpu:H100`).
- Sends no heartbeats from a worker with nothing running, beyond one on each connection, and aborts executions the engine no longer lists as the worker's after a reconnect.
- Shows `coflux queue` once, rather than watching it, when its output isn't a terminal.
- Prints the IDs `submit --no-wait -o json` does with `submit -o json`, and the run's `result`, as `runs result -o json` gives it, rather than the whole run (which `runs inspect -o json` gives).

Fixes:

- Refuses arguments to a command that takes none, rather than ignoring them: `workspaces archive staging` archived the configured workspace, not `staging`.
- Sends each target's timeout from `manifests register`.
- Prints the right dates in `inputs list` and `inputs inspect`.
- Lists inputs newest first in `inputs list`, with each one's title in place of two columns that were always empty.
- Keeps a target's stream buffer and timeout in `manifests register`.
- Takes the latest attempt by its number, so that attempt 10 comes after attempt 9, and orders steps by number in the run tree and `queue`.
- Shows the result of any attempt with `runs result <run>:<step>:<attempt>`, not only the latest.
- Labels each attempt's logs with its step and attempt in `logs`.
- Counts what a worker is running now as its load in `sessions list` and `queue`, rather than every execution it has been given.
- Prints the new execution's ID from `runs rerun` when it isn't on a terminal.
- Keeps tables aligned when a value has characters outside ASCII.
- Lists pools, assets, workspaces and tokens in a fixed order.
- Passes on an awaited execution that was abandoned or crashed, rather than reporting a select error.
- Cleans up executor processes that have finished, which were left as zombies holding file descriptors.
- Sets a Kubernetes pool's resource limits with `--set resources.limits.memory=2Gi`, which was kept under a name with a dot in it and never applied.
- Shows the settings `pools get` left out (a Kubernetes pool's CA certificate, resources, labels, annotations and the rest, and a Docker pool's network mode), and a worker's session, execution count and what its launcher last said of it in `pools workers`.
- Lists a new pool's modules in the plan `pools import` prints.
- Keeps a value set under `env`, `labels`, `annotations` or `nodeSelector` as text (`--set env.PORT=8080`), which was sent as a number or a boolean when it looked like one, and refused.
- Says a deleted pool isn't found in `pools get`, rather than printing an empty one.
- Passes what an executor writes to its real stderr (a logging handler set up at import, a subprocess) on to the worker's, which nothing read before, so that a task writing enough of it hung.
- Tells the engine that an execution has ended when its arguments can't be fetched or its process can't be started, which kept its slot.
- Fetches an execution's arguments, and stream items, without holding up anything else the engine says, such as an abort. A blob store that doesn't start answering within 60 seconds is given up on.
- Asks again for an execution to be suspended, when the connection is lost before the engine hears of it. The execution was left waiting to be stopped.
- Asks the engine again, once there's a connection, for whatever an execution was asking when the connection was lost, or while there was none: submitting a child or an input, publishing to or reading the catalog, putting or getting an asset, and flushing checkpoints, for instance. The execution was given an error. A child is only made once, though the engine may be asked for it twice.
- Sends an execution's last checkpoint before its result when both were given while there was no connection. The checkpoint was lost.
- Sends again the items of a stream, and its close, that the engine hasn't confirmed when the connection is lost, in order. They were dropped, which left gaps in the stream, and had a step that had succeeded run again when the close was among them. While there's no connection, up to 1,000 are kept for each execution, after which its producer waits.
- Closes a stream with an error when one of its items can't be stored, and ends a consumer's subscription with one when an item can't be fetched, rather than going on without it.
- Waits to send a message to the engine when many are queued, rather than dropping it.
- Subscribes to a stream once there's a connection, if there wasn't one when it was asked to.
- Keeps a worker's downloaded blobs in a temporary directory that only its user can read, removed when it exits. The directory was named after the session's token, which other users of the machine could see.
- Downloads a blob that's wanted several times at once only once, and doesn't take one that's still downloading for the whole of it.

## 0.12.0

Enhancements:

- Supports streams: runs producer generators against server-granted demand (with idle timers), and routes stream items to consumers.
- Supports checkpoints: throttles and orders checkpoint writes, flushing them before an execution suspends or exits.
- Supports partial blob reads (byte ranges) from HTTP and S3 stores.
- `submit` fills in omitted trailing arguments from the workflow's declared defaults, so the cache, memo and defer keys match a call that spells them out.
- `queue` shows the inputs and stream items that queued executions are waiting on.
- In `--dev`/`--watch` mode, a module that fails to import on reload is logged and the worker keeps running (serving whatever loaded) rather than exiting. The first run is still strict.

## 0.11.0

Enhancements:

- Adds `--drain-timeout` flag to `worker` (default: 2 minutes) for gracefully draining in-flight executions on shutdown or reload. A second signal aborts the drain early; a third forces exit.
- Adds `inputs list`, `inputs inspect`, `inputs respond` and `inputs dismiss` commands for managing input requests from the CLI.

## 0.10.0

Enhancements:

- Updates `server` command to set default project ("default"), and improve Docker lifecycle handling.
- Updates `worker` command to infer adapter (to avoid running `setup`).
- Adds `--type kubernetes` support for `pools create` and `pools update`.
- Adds `pools disable` and `pools enable` commands.
- Adds `pools export` and `pools import` commands.
- Adds `--accepts` flag for pool commands.
- Adds `--requires`, `--memo`/`--no-memo`, `--delay`, and `--retries` flags to `submit`.

## 0.9.0

First release of the Go CLI, replacing the previous Python-based CLI.

Enhancements:

- Rewritten in Go for faster startup and standalone distribution (no Python dependency).
- Adds `submit`, `runs inspect`, `runs result`, `runs rerun`, `runs cancel` and `logs` commands.
- Adds `manifests inspect`, `manifests discover` and `manifests register` commands.
- Adds `assets inspect`, `assets download` and `blobs get` commands.
- Adds `workspaces list`, `workspaces create`, `workspaces pause` and `workspaces resume` commands.
- Adds `tokens list`, `tokens create` and `tokens revoke` commands.
- Supports real-time log streaming with `logs --follow`.
- Supports JSON output (`--output json`) across all commands.
- Workers automatically create workspaces on first connection.
- Workers gracefully handle server restarts and reconnect automatically.
- Supports authenticated connections to the server (token-based and Studio auth).
- Validates API version compatibility with the server.
- Validates protocol version compatibility with language adapters.
