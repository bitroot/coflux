# Lambda pool

Runs Coflux workers as AWS Lambda invocations. Each invocation runs one
`coflux worker`, which by default takes one execution and leaves.

- `handler.py` - the function's handler: runs `coflux worker` with the
  arguments and environment the invocation carries, and returns when it
  exits. Any function that does the same will do.
- `Dockerfile` - an image with the handler, the CLI, the adapter and
  `lambda_demo.py`.
- `deploy.toml` - how to build the image, the function's settings, and the
  pool, for `scripts/deploy-pool.py`.

## Deploying

`deploy.toml` describes the image and the pool, and
`scripts/deploy-pool.py` builds the image, pushes it to ECR, points the
function at it (creating the function, and an execution role for it, the
first time), then creates or updates the pool and registers
`lambda_demo`:

```bash
# From this directory, with AWS credentials for the account in your
# environment, and coflux configured for the engine and workspace
../../scripts/deploy-pool.py
../../scripts/deploy-pool.py --dry-run   # show what it would do
```

`--set` overrides launcher fields for this deploy, as `coflux pools
update --set` does - for an engine host that changes between sessions,
say. The pool is imported as the file (plus any `--set`) describes it, so
an override left off a later deploy is removed from the pool. Run it
again whenever the code changes.

The engine needs `lambda:InvokeFunction` and
`lambda:GetFunctionConfiguration` on the function. The worker connects
out to the engine, so the engine has to be reachable from the function.

## Trying it against a local engine

The function has to reach the engine, so expose it with a tunnel. A dev
engine restricted to one project (`COFLUX_PROJECT`) answers on any host,
so a quick Cloudflare tunnel will do:

```bash
cloudflared tunnel --url http://localhost:7777
# ... prints https://<something>.trycloudflare.com
```

The engine calls Lambda with the credentials in its environment. It
doesn't read AWS profiles, so start it with the profile's credentials
exported (these are temporary - start it again with new ones when they
expire):

```bash
eval "$(aws configure export-credentials --format env)"
coflux engine --launcher lambda   # and whatever else it's started with
```

Then deploy, pointing the workers at the tunnel:

```bash
../../scripts/deploy-pool.py \
  --set engineHost=<something>.trycloudflare.com --set engineSecure=true

coflux submit lambda_demo/fan_out 10
coflux pools launches lambda --watch
```

`nap` shows what happens to work that would outlast the function: with a
45 second timeout, `coflux submit lambda_demo/nap 300` times out after 35
seconds, and the worker leaves cleanly, rather than being lost when Lambda
ends the invocation.
