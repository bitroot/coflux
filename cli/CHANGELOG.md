## 0.13.0

Enhancements:

- Adds `--type ecs` support for `pools create` and `pools update`, including the `roleArn` and `roleExternalId` fields for a role to assume before calling ECS.
- Adds `--type lambda` support for `pools create` and `pools update` (`function`, `qualifier`).
- Adds the `launchPolicy`, `maxWorkers`, `maxExecutions` and `maxDuration` pool fields (exported as `launch_policy`, `max_workers`, `max_executions` and `max_duration`).
- Adds the `idleTimeout` pool field, for how long a pool keeps an idle worker before stopping it (`--set idleTimeout=5m`, exported as `idle_timeout = "5m"`).
- Adds `secrets set`, `secrets list` and `secrets delete`. Pools refer to secrets by name (`tokenSecret`, `credentialsSecret`, `envSecrets`) instead of holding credentials, so `pools export` no longer needs `--include-secrets`. Each secret is set for one or more workspace patterns, given as a required `--workspaces`, in the same language `tokens create --workspaces` uses.
- The worker exits when the engine asks it to (a `stop` command over its connection, sent to a pool worker that has been idle past its pool's timeout), draining in-flight executions first as it does on SIGTERM.

Changes:

- `coflux server` is now `coflux engine`, as the server is now called the engine. Its settings move with it: the `[server]` section of `coflux.toml` is `[engine]`, and `COFLUX_SERVER_*` variables are `COFLUX_ENGINE_*`. The old names still work for now, with a warning.
- `coflux engine` runs the engine without Docker. It downloads the engine executable matching the CLI's version the first time, and keeps it in the user cache directory. `--docker` (or `--image`) runs it in Docker as before, and `--binary` runs a given executable.
- A worker that stops while a batch of logs or metrics is still being sent waits for it, rather than exiting and losing it. `cf.flush()` waits for it too.
- `coflux logs` orders what it prints by time, whatever order the engine returns entries in.
- A worker whose connection the engine refuses says why, once, and leaves it longer before each further attempt, up to five minutes rather than ten seconds. That covers a project that isn't being served, and one that already has as many workers connected as it's allowed.
- An error from the engine that comes with details shows them, as in `limit_exceeded (limit: runSteps, max: 1000)` for a step that would be one too many for its run.
- `coflux queue` shows an execution that's waiting because its project is on hold.
- `coflux login` keeps a login for each Studio (as `COFLUX_STUDIO_URL` names it), rather than one that the next login replaces, and the token it stores is only ever sent to the Studio that gave it. `coflux logout` removes the login to the Studio in use, or with `--all`, to every one, and has Studio revoke the token, rather than only forgetting it. A login from an earlier version is kept, as the default Studio's. The credentials file keeps logins by account within each Studio, though a login still replaces any other to the same Studio.
- When Studio won't give a token for a team (the user isn't in it, say), the CLI says what Studio said, rather than printing its response.
- `sessions list` shows who started each session: a user, or a token. A pool's own workers show nobody.
- A team needn't be set to authenticate through Studio where just one of your teams has a project at the engine's host: Studio works out which. It's only asked about an engine that refuses a request without a token.
- A request that's refused as `unauthorized` when no token was sent says so, and how to give one: a team, to authenticate through Studio, or a token.
- A worker with nothing running doesn't send heartbeats. A worker that reconnects aborts any execution the engine no longer lists as its own, and stops reporting an execution in heartbeats once its result has been queued.
- Durations are written as durations. `submit --delay` takes `30s` or `5m` rather than a bare number of seconds, and no longer accepts one; `logs.flush_interval` and `metrics.flush_interval` in `coflux.toml` are duration strings (`"500ms"`) rather than floats, and a bare number is now an error rather than being read as nanoseconds. Both need editing by hand.
- Follows the engine's rename of duration fields: the manifest and submission payloads carry `delayMs`, `timeoutMs`, `maxAgeMs`, `backoffMinMs` and `backoffMaxMs`, and the worker protocol carries `max_age_ms`, `backoff_min_ms` and `backoff_max_ms`. A CLI of this version needs an engine of this version, as before.
- A project is addressed by its host alone (`<project>.<host>`, or any host for an engine serving one project). `--project` and `project` in `coflux.toml` are removed, and using either is an error that says so.
- The pool fields `serverHost` and `serverSecure` are `engineHost` and `engineSecure` (exported as `engine_host` and `engine_secure`). The old names are still accepted by `--set`, `--unset` and `pools import`.
Fixes:

- `manifests register` sends each target's timeout, as a worker registering its own manifests already did. Workflows registered this way had been left without one.
- `inputs list` and `inputs inspect` print when an input was created and answered. They had read the engine's milliseconds as seconds, so the dates were tens of thousands of years off.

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
