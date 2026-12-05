---
sidebar_label: CLI
---

# CLI reference

## Global flags

These flags are available on all commands:

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--host` | | `localhost:7777` | Engine host (on a multi-project engine, the project's subdomain, e.g. `myproject.localhost:7777`) |
| `--token` | | | Authentication token |
| `--team` | `-t` | | Team ID (for Studio auth) |
| `--workspace` | `-w` | `default` | Workspace name |
| `--output` | `-o` | | Output format (`json`) |
| `--config` | `-c` | `coflux.toml` | Configuration file path |
| `--log-level` | | `info` | Log level (`debug`, `info`, `warn`, `error`) |

## `coflux submit`

Submit a workflow run.

```bash
coflux submit <module/target> [arguments...]
```

Arguments are passed as JSON strings.

It waits for the run: in a terminal showing its steps as they go, and otherwise printing the run's ID. The exit code says whether the run succeeded. With `-o json` it prints the run's, step's and execution's IDs, as with `--no-wait`, and once the run has one, its `result`, as `runs result -o json` gives it:

```json
{
  "runId": "RRRC",
  "stepId": "RRRC:1",
  "executionId": "RRRC:1:1",
  "result": { "type": "value", "value": { "type": "raw", "data": ["0@host", "1@host"], "references": [] } }
}
```

The execution is the one the result came from, which is a later attempt if the step was retried. The whole run is `runs inspect -o json`.

| Flag | Description |
|------|-------------|
| `--no-wait` | Submit and exit without waiting for completion |
| `--idempotency-key` | Deduplication key |
| `--catalog` | Run as of a [catalog](./catalog.md) version (`path@n`): every execution in the run sees the catalog as it was then. `latest` pins the run to the catalog as of submission |
| `--requires` | Override requires tags (can be repeated) |
| `--no-requires` | Clear requires |
| `--memo` / `--no-memo` | Override memoisation |
| `--delay` | Override delay, as a duration (e.g. `30s`, `5m`) |
| `--retries` | Override retry limit (0 = no retries) |

```bash
coflux submit myapp/process '"arg1"' '42'
coflux submit --no-wait myapp/long_job '"data"'
coflux submit --requires gpu:A100 --memo myapp/train '"config"'
coflux submit -o json myapp/process '"arg1"' | jq .result.value
```

## `coflux runs`

### `coflux runs list`

List the runs most recently started in the workspace, across its workflows, newest first. The engine lists the latest 100, which is what the filters apply to.

A run's status is `running` or `queued` while anything of it is unfinished. After that it's how its first step ended: `completed`, `errored`, `aborted` or `cancelled`.

| Flag | Description |
|------|-------------|
| `--module` | Only runs of this module's workflows |
| `--status` | Only runs with this status |

### `coflux runs inspect <run-id>`

Inspect a run (target, status, timestamps, step/execution counts).

| Flag | Description |
|------|-------------|
| `--no-wait` | Return snapshot without waiting |

### `coflux runs result <target>`

Get the result of a run, step, or execution.

Target format: `<run-id>`, `<run-id>:<step>`, or `<run-id>:<step>:<attempt>`.

### `coflux runs rerun <step-id>`

Re-run a step. Step ID format: `<run-id>:<step>`.

| Flag | Description |
|------|-------------|
| `--no-wait` | Re-run and exit without waiting |
| `--catalog` | The [catalog](./catalog.md) snapshot for the new attempt: a version (`path@n`) or `latest`. By default it sees what the previous attempt saw |

### `coflux runs cancel <execution-id>`

Cancel an execution and all its descendants.

## `coflux logs`

```bash
coflux logs <run-id> [<run-id>:<step>:<attempt>]
```

Fetch logs for a run or specific execution.

| Flag | Short | Description |
|------|-------|-------------|
| `--follow` | `-f` | Stream logs in real-time |
| `--from` | | Only include logs after this timestamp (unix ms) |

## `coflux worker`

```bash
coflux worker [modules...]
```

Start a worker. Modules can be given as arguments or as `worker.modules` in `coflux.toml`; a package is scanned recursively. With neither, every module in the working directory is hosted.

| Flag | Description |
|------|-------------|
| `--dev` | Development mode (implies `--watch` and `--register`) |
| `--all-modules` | Host every module in the working directory, even if `coflux.toml` sets `worker.modules` |
| `--watch` | Watch for file changes and reload |
| `--register` | Register modules with engine |
| `--concurrency` | Max concurrent executions (default: CPU count + 4, max 32) |
| `--provides` | Features worker provides (e.g., `gpu:A100`, or `gpu` for [any value](./pools.md#tags-with-any-value)) |
| `--accepts` | Tags executions must have |
| `--adapter` | Adapter command |
| `--session` | Session ID (for pool-launched workers) |
| `--drain-timeout` | How long to wait for in-flight executions to finish on shutdown or reload (default: `2m`; `0` = wait indefinitely) |

On `SIGINT`/`SIGTERM` the worker stops accepting new executions and drains the in-flight ones (up to `--drain-timeout`). Sending the signal a second time aborts the drain early; a third time forces an immediate exit. The same drain runs between reloads in `--watch` / `--dev` mode.

## `coflux setup`

Interactive configuration wizard. Creates `coflux.toml`.

| Flag | Short | Description |
|------|-------|-------------|
| `--host` | `-H` | Engine host |
| `--workspace` | `-w` | Workspace name |
| `--adapter` | | Adapter command |
| `--detect` | | Auto-detect adapter |

## `coflux engine`

Start a local engine. It's downloaded the first time, to match the CLI's version, or run in Docker with `--docker`. See [engine configuration](/engine_config). (`coflux server` is a deprecated alias.)

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--port` | `-p` | `7777` | Engine port |
| `--data-dir` | `-d` | `./data` | Data directory |
| `--docker` | | | Run the engine in Docker |
| `--image` | | | Docker image (implies `--docker`) |
| `--binary` | | | Engine executable to run, instead of the one downloaded |
| `--project` | | | Single-project mode |
| `--public-host` | | | Public host (use `%` prefix for subdomain routing) |
| `--no-auth` | | | Disable authentication |
| `--super-token` | | | Super token |
| `--super-token-hash` | | | Pre-hashed super token (SHA-256 hex) |
| `--secret` | | | Engine secret, for signing tokens and encrypting secrets |
| `--team` | | | Allowed team IDs for Studio auth |
| `--launcher` | | | Allowed launcher types (`docker`, `process`, `kubernetes`, `ecs`, `lambda`) |

## `coflux login` / `coflux logout`

Authenticate with Coflux Studio using a device authorization flow.

| Flag | Description |
|------|-------------|
| `--no-browser` | Don't open browser automatically (`login` only) |

## `coflux workspaces`

| Command | Description |
|---------|-------------|
| `workspaces list` | List workspaces |
| `workspaces create <name>` | Create a workspace (`--base` for inheritance) |
| `workspaces update` | Update workspace (`--name`, `--base`, `--no-base`) |
| `workspaces pause` | Pause a workspace |
| `workspaces resume` | Resume a paused workspace |
| `workspaces archive` | Archive a workspace |

## `coflux manifests`

| Command | Description |
|---------|-------------|
| `manifests discover [modules...]` | Discover targets without registering |
| `manifests register [modules...]` | Register targets with the engine |
| `manifests archive <module>` | Archive a module |
| `manifests inspect` | List registered modules and targets (`--watch`) |

All manifest commands accept `--adapter` to specify the adapter command. `discover` and `register` resolve modules the way `coflux worker` does, and take `--all-modules`.

## `coflux pools`

| Command | Description |
|---------|-------------|
| `pools list` | List pools |
| `pools get <name>[@<version>]` | Get pool configuration, or the pool as it was at a version |
| `pools create <name>` | Create a pool, of a type (`--type`) or from another pool, as it is or as it was at a version (`--from <name>[@<version>]`, with `--set` and `--unset` for what's different) |
| `pools update <name>` | Update a pool (`--no-check`) |
| `pools delete <name>` | Delete a pool |
| `pools disable <name>` | Disable a pool (drain workers) |
| `pools enable <name>` | Re-enable a pool (`--no-check`) |
| `pools restart <name>` | Replace a pool's workers: each is drained, and others launched as there's work |
| `pools versions <name>` | List a pool's versions, newest first, with who made each and what it changed (`--limit`). `pools get <name>@<version>` shows the pool as it was at one |
| `pools restore <name>@<version>` | Put a pool back to how it was at a version, as a new version, saved as any change is (`--no-check`). Makes a deleted pool again |
| `pools check <name>` | Check that a pool can launch workers, without launching one. Exits with an error if a launch would fail. The same check is made when a pool is created, enabled, imported, or changed in what its workers are started with, and the save refused if it fails, unless given `--no-check` |
| `pools workers <pool> [worker-id]` | View a pool's workers (`--watch`) |
| `pools drain <pool> <worker-id>` | Drain a worker: no new work, and stopped once it's finished |
| `pools undrain <pool> <worker-id>` | Put a drained worker back into service, if it hasn't been asked to stop, and wasn't drained for its pool being changed, restarted or deleted |
| `pools export` | Export pool configs as TOML (`-o`, `--only`, where `<name>@<version>` is a pool as it was at a version) |
| `pools import [file]` | Import pool configs from TOML or stdin. Declarative: pools absent from the file are deleted. Flags: `--dry-run`, `--yes`, `--only`, `--no-check` |

### Pool creation flags

| Flag | Description |
|------|-------------|
| `--type` | Launcher type: `kubernetes`, `docker`, `process`, `ecs`, `lambda` (required, unless `--from` is given) |
| `--from` | A pool to make it from, as `<name>` or `<name>@<version>`, in place of `--type` |
| `--set` | Set a field (e.g., `--set image=myapp:latest`, `--set env.KEY=VALUE`) |
| `--unset` | With `--from`, a field to leave unset |
| `--modules`, `-m` | Modules to host, comma-separated; a name covers its submodules. Unset: all |
| `--provides` | Features workers provide |
| `--accepts` | Tags executions must have |
| `--no-check` | Save it without asking its launcher whether it could launch |

### Pool update flags

| Flag | Description |
|------|-------------|
| `--set` | Set a field |
| `--unset` | Unset a field |
| `--modules`, `-m` | Modules to host, comma-separated; a name covers its submodules. `--unset modules` for all |
| `--provides` / `--no-provides` | Set or clear provides |
| `--accepts` / `--no-accepts` | Set or clear accepts |
| `--no-check` | Save it without asking its launcher whether it could launch |

See [pools](./pools.md) for launcher-specific fields.

## `coflux tokens`

| Command | Description |
|---------|-------------|
| `tokens list` | List service tokens |
| `tokens create` | Create a token (`--name`, `--workspaces`) |
| `tokens revoke <id>` | Revoke a token |

## `coflux secrets`

| Command | Description |
|---------|-------------|
| `secrets set <name>` | Set a secret's value from stdin (`--workspaces`, `--from-env`, `--from-file`) |
| `secrets list` | List secrets (names, workspaces and versions) |
| `secrets delete <name>` | Delete a secret (`--workspaces`) |

## `coflux inputs`

| Command | Description |
|---------|-------------|
| `inputs list` | List pending inputs (`--run` to filter by run ID, `--all` to include recent inputs that aren't pending) |
| `inputs inspect <input-id>` | Show a prompt's template, schema, and current state |
| `inputs respond <input-id> <value>` | Submit a response (value as JSON) |
| `inputs dismiss <input-id>` | Dismiss a prompt |

See [inputs](./inputs.md) for the workflow side of the API.

## `coflux assets`

| Command | Description |
|---------|-------------|
| `assets inspect <id>` | List asset entries (`--match` to filter) |
| `assets download <id>` | Download asset files (`--to`, `--match`, `--force`) |

## `coflux catalog`

| Command | Description |
|---------|-------------|
| `catalog list [prefix]` | Paths and their latest versions, optionally under a prefix |
| `catalog inspect <path>` | The versions at a path, newest first (`--limit`, default 20, at most 500) |
| `catalog get <path>[@<number>]` | Print the value at a path, or of a specific version |
| `catalog publish <path> <json>` | Publish a JSON value at a path |
| `catalog publish <path> --asset <asset-id>` | Publish an existing asset at a path |
| `catalog download <path>[@<number>]` | Download the assets held by the value at a path; several restore into subdirectories by key (`--to`, `--match`, `--force`) |

## `coflux blobs`

### `coflux blobs get <key>`

Retrieve a blob by key. Use `-o` to write to a file (default: stdout).

## `coflux sessions`

### `coflux sessions list`

List active sessions (`--watch` to watch for changes).

## `coflux queue`

Show the execution queue. The "Waiting on" column lists what each queued or suspended execution is waiting on: other executions, inputs, stream items, or a limit. One that's ready and hasn't been taken says why no worker has it: that one is starting, that the pool that would launch one is failing (with its latest error, and when it's next tried), disabled or at its worker limit, or that nothing hosts its module. In a terminal it's watched as it changes; otherwise (piped, or in a script) it's shown once. Use `--no-watch` for a snapshot in a terminal too, and `-o json` to dump the raw topic.
