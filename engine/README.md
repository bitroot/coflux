# Coflux engine

What workers, the CLI and Studio connect to. It orchestrates runs, and keeps their data.

- `core/`: the orchestration engine. It has no access to Node: everything it needs
  from where it runs goes through `host.ts`.
- `data/`: logs, metrics and blobs, kept apart from orchestration.
- `launchers/`: the Kubernetes, ECS and Lambda launchers, which only need `fetch`.
- `node/`: the self-hosted engine, on Node, with the process and Docker launchers.
- `bench/`: a load generator, for either host.

## Running it locally

The simplest way is through the CLI, with nothing else installed:

```bash
coflux engine --no-auth
```

It downloads the engine matching the CLI's version the first time, keeps it in the
user cache directory, and runs it on port 7777 with its data in `./data`. Workers that
pools launch with the process launcher run on this machine. With `--docker` the CLI
runs the engine in Docker instead.

A development build of the CLI has no released engine to match, so build one and
point the CLI at it:

```bash
npm --prefix engine install
npm --prefix engine run build:binary
coflux engine --binary engine/dist/coflux-engine --no-auth
```

Or run it straight from source, with Node 26:

```bash
npm --prefix engine install
COFLUX_REQUIRE_AUTH=false npm --prefix engine start
```

It listens on port 7777, serves one project called `default`, and keeps its data in
`./data`. Then follow the getting started guide from "Defining workflows".

Or with Docker, from the repository root:

```bash
docker build -t coflux .
docker run -p 7777:7777 -v "$(pwd)/data:/data" -e COFLUX_REQUIRE_AUTH=false coflux
```

`coflux engine --image <image id>` runs a local image too. Pass the `sha256:` id from
`docker image inspect`, because the CLI only skips pulling for those.

## Settings

All optional.

| Variable | Default | |
|---|---|---|
| `PORT` | `7777` | |
| `COFLUX_DATA_DIR` | `data` | Databases, archived runs, blobs and worker output |
| `COFLUX_PROJECT` | `default` | Serves only this project, on any host |
| `COFLUX_PUBLIC_HOST` | | The public host. Starting it with `%.`, as in `%.localhost:7777`, serves a project per subdomain, and then there's no default project |
| `COFLUX_REQUIRE_AUTH` | `true` | `false` turns authentication off, for local use only |
| `COFLUX_SUPER_TOKEN_HASH` | | SHA-256 hex of a token with full access |
| `COFLUX_SECRET` | | Signs service tokens and encrypts secrets. Neither works without it |
| `COFLUX_STUDIO_URL` | `https://studio.coflux.com` | Where Studio's signing keys come from |
| `COFLUX_STUDIO_TEAMS` | | Studio teams whose members can sign in, comma-separated |
| `COFLUX_ALLOW_ORIGINS` | | Origins allowed by CORS, comma-separated, such as a local Studio |
| `COFLUX_LAUNCHER_TYPES` | | Launchers pools may use: `process`, `docker`, `kubernetes`, `ecs`, `lambda` |
| `COFLUX_CLI_PATH` | `coflux` | The CLI the process launcher runs |
| `COFLUX_TELEMETRY_RETENTION_DAYS` | `30` | How long logs and metrics are kept, with `0` for ever |
| `COFLUX_ARCHIVE_THRESHOLD` | 6 GB | Database size in bytes beyond which settled runs are archived |
| `COFLUX_HOLD` | | Puts every project on hold, for this reason (a word, such as `maintenance`): what's running finishes, nothing more is given to workers, and no new runs are taken |
| `COFLUX_MAX_RUN_STEPS` | | The most steps a run may have |
| `COFLUX_MAX_WORKERS` | | The most workers a project may have connected |
| `COFLUX_MAX_QUEUED` | | The most executions a project may have waiting for a worker |

A request's project is the one its host names: the subdomain under a `%.` public host,
or the `COFLUX_PROJECT` the engine is pinned to. Nothing else in a request picks a
project, so a Studio sign-in, which is for a host, is for one project.

## Development

```bash
npm --prefix engine run typecheck
npm --prefix engine test

# The e2e suite, which runs the engine from source
go build -C cli -o coflux ./cmd/coflux
COFLUX_BIN=cli/coflux pytest tests -n auto --timeout=120

# Or against a built executable
COFLUX_ENGINE_COMMAND=engine/dist/coflux-engine \
  COFLUX_BIN=cli/coflux pytest tests -n auto --timeout=120
```

The pool tests need the longer timeout: some wait out a 30s stop grace period or a
60s function timeout.
