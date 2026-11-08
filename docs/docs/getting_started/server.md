# 2. Starting the server

Use the CLI to start the server locally:

```bash
coflux server --no-auth
```

The `--no-auth` flag disables authentication, which simplifies getting started. See the [authentication documentation](/authentication) for options for setting up authentication for production use.

By default, the server uses a project called "default". Use `--project` to choose a different name — a _project_ is a top-level unit of isolation with its own data, orchestration process, and set of workspaces. See [server configuration](/server_config) for more details.

:::note
The first time, the CLI downloads the server to match its version, and keeps it in your user cache directory. The server keeps its data in `./data`.

Alternatively you can run the server in Docker, with `coflux server --docker --no-auth`, or with Docker directly:

```bash
docker run \
  --pull always \
  -p 7777:7777 \
  -v $(pwd):/data \
  -e COFLUX_REQUIRE_AUTH=false \
  ghcr.io/bitroot/coflux
```
:::

The server is now running on `localhost:7777`.

Next, we can define a workflow...
