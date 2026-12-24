import json
import os
import subprocess

_bin = os.environ.get("COFLUX_BIN", "coflux")
# A path is taken from where the suite is run, as some workers start elsewhere.
BIN = os.path.abspath(_bin) if os.sep in _bin else _bin


def _build_env(env_vars=None):
    """Build a clean subprocess env, optionally with extra COFLUX_ variables.

    Keys like "logs_flush_interval" are translated to
    "COFLUX_LOGS_FLUSH_INTERVAL". PATH is always included.
    """
    env = {"PATH": os.environ["PATH"]}
    # A CLI built with coverage writes its counters here.
    if "GOCOVERDIR" in os.environ:
        env["GOCOVERDIR"] = os.environ["GOCOVERDIR"]
    if env_vars:
        for key, value in env_vars.items():
            env[f"COFLUX_{key.upper()}"] = value
    return env


def _coflux(
    *args,
    host=None,
    workspace="default",
    output="json",
    env_vars=None,
    input=None,
):
    cmd = [BIN]
    if host:
        cmd.extend(["--host", host])
    if workspace:
        cmd.extend(["--workspace", workspace])
    if output:
        cmd.extend(["--output", output])
    cmd.extend(args)
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=_build_env(env_vars),
        check=True,
        timeout=30,
        input=input,
    )


def submit(target, *arguments, host=None, workspace="default"):
    result = _coflux(
        "submit", "--no-wait", target, *arguments, host=host, workspace=workspace
    )
    return json.loads(result.stdout)


def runs_result(run_id, host=None, workspace="default"):
    result = _coflux("runs", "result", run_id, host=host, workspace=workspace)
    return json.loads(result.stdout)


def runs_inspect(run_id, host=None, workspace="default"):
    result = _coflux(
        "runs", "inspect", "--no-wait", run_id, host=host, workspace=workspace
    )
    return json.loads(result.stdout)


def runs_rerun(step_id, host=None, workspace="default"):
    result = _coflux(
        "runs", "rerun", "--no-wait", step_id, host=host, workspace=workspace
    )
    return json.loads(result.stdout)


def queue(host=None, workspace="default"):
    result = _coflux("queue", host=host, workspace=workspace)
    return json.loads(result.stdout)


def workspaces_create(name, base=None, host=None, workspace="default"):
    args = ["workspaces", "create", name]
    if base is not None:
        args.extend(["--base", base])
    _coflux(*args, host=host, workspace=workspace, output=None)


def manifests_register(*modules, adapter=None, host=None, workspace="default"):
    args = ["manifests"]
    if adapter:
        args.extend(["--adapter", adapter])
    args.append("register")
    args.extend(modules)
    _coflux(*args, host=host, workspace=workspace, output=None)


def manifests_inspect(host=None, workspace="default"):
    result = _coflux("manifests", "inspect", host=host, workspace=workspace)
    return json.loads(result.stdout)


def assets_inspect(asset_id, host=None, workspace="default"):
    result = _coflux("assets", "inspect", str(asset_id), host=host, workspace=workspace)
    return json.loads(result.stdout)


def assets_download(asset_id, dest_dir, host=None, workspace="default"):
    _coflux(
        "assets",
        "download",
        str(asset_id),
        "--to",
        dest_dir,
        host=host,
        workspace=workspace,
        output=None,
    )


def catalog_list(prefix=None, host=None, workspace="default"):
    args = ["catalog", "list"] + ([prefix] if prefix else [])
    result = _coflux(*args, host=host, workspace=workspace)
    return json.loads(result.stdout)


def catalog_inspect(path, host=None, workspace="default"):
    result = _coflux("catalog", "inspect", path, host=host, workspace=workspace)
    return json.loads(result.stdout)


def catalog_publish(path, asset_id, host=None, workspace="default"):
    """Publish an existing asset at a path."""
    result = _coflux(
        "catalog", "publish", path, "--asset", asset_id, host=host, workspace=workspace
    )
    return json.loads(result.stdout)


def catalog_download(ref, dest_dir, host=None, workspace="default"):
    _coflux(
        "catalog",
        "download",
        ref,
        "--to",
        dest_dir,
        host=host,
        workspace=workspace,
        output=None,
    )


def blobs_get(key, output_path, host=None, workspace="default"):
    _coflux(
        "blobs",
        "get",
        key,
        "-o",
        output_path,
        host=host,
        workspace=workspace,
        output=None,
    )


def inputs_respond(input_id, value, host=None, workspace="default"):
    _coflux(
        "inputs",
        "respond",
        str(input_id),
        json.dumps(value),
        host=host,
        workspace=workspace,
        output=None,
    )


def logs_get(run_id, host=None, workspace="default"):
    result = _coflux("logs", run_id, host=host, workspace=workspace)
    return json.loads(result.stdout)


def logs_follow(run_id, host=None, workspace="default"):
    """Follow a run's logs, as a process that writes an entry a line as JSON."""
    cmd = [BIN]
    if host:
        cmd.extend(["--host", host])
    if workspace:
        cmd.extend(["--workspace", workspace])
    cmd.extend(["--output", "json", "logs", "--follow", run_id])
    return subprocess.Popen(
        cmd, env=_build_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )


def _pools_set_args(
    modules=None,
    provides=None,
    process_dir=None,
    adapter=None,
    concurrency=None,
    idle_timeout=None,
    env=None,
):
    """Build --set/--modules/--provides args for pool create/update."""
    args = []
    if modules:
        args.extend(["--modules", ",".join(modules)])
    if provides:
        for key, values in provides.items():
            args.extend(["--provides", ",".join(f"{key}:{v}" for v in values)])
    if process_dir:
        args.extend(["--set", f"directory={process_dir}"])
    if adapter:
        args.extend(["--set", f"adapter={json.dumps(adapter)}"])
    if concurrency:
        args.extend(["--set", f"concurrency={concurrency}"])
    if idle_timeout is not None:
        args.extend(["--set", f"idleTimeout={idle_timeout}"])
    if env:
        for k, v in env.items():
            args.extend(["--set", f"env.{k}={v}"])
    return args


def pools_create(
    name,
    type,
    modules=None,
    provides=None,
    process_dir=None,
    adapter=None,
    idle_timeout=None,
    env=None,
    sets=(),
    check=True,
    host=None,
    workspace="default",
):
    """Create a pool, which the engine refuses if its launcher says it
    wouldn't launch, unless it's not to be checked."""
    args = ["pools", "create", name, "--type", type]
    if not check:
        args.append("--no-check")
    args.extend(
        _pools_set_args(
            modules=modules,
            provides=provides,
            process_dir=process_dir,
            adapter=adapter,
            idle_timeout=idle_timeout,
            env=env,
        )
    )
    for field in sets:
        args.extend(["--set", field])
    _coflux(*args, host=host, workspace=workspace, output=None)


def pools_update(name, concurrency=None, env=None, host=None, workspace="default"):
    args = ["pools", "update", name]
    args.extend(_pools_set_args(concurrency=concurrency, env=env))
    _coflux(*args, host=host, workspace=workspace, output=None)


def pools_list(host=None, workspace="default"):
    result = _coflux("pools", "list", host=host, workspace=workspace)
    return json.loads(result.stdout)


def pools_get(name, host=None, workspace="default"):
    result = _coflux("pools", "get", name, host=host, workspace=workspace)
    return json.loads(result.stdout)


def pools_delete(name, host=None, workspace="default"):
    _coflux("pools", "delete", name, host=host, workspace=workspace, output=None)


def pools_workers(name, host=None, workspace="default"):
    result = _coflux("pools", "workers", name, host=host, workspace=workspace)
    return json.loads(result.stdout)


def pools_check(name, host=None, workspace="default"):
    """What checking a pool found, whether or not it could launch, which the
    command exits with an error for."""
    try:
        result = _coflux("pools", "check", name, host=host, workspace=workspace)
    except subprocess.CalledProcessError as error:
        return json.loads(error.stdout)
    return json.loads(result.stdout)


def pools_export(host=None, workspace="default"):
    result = _coflux("pools", "export", host=host, workspace=workspace, output=None)
    return result.stdout


def secrets_set(name, value, workspaces, host=None, workspace="default"):
    """Set a secret, with the value on stdin as a user would give it."""
    args = ["secrets", "set", name, "--workspaces", workspaces]
    _coflux(*args, host=host, workspace=workspace, output=None, input=value)


def worker(
    modules,
    adapter,
    concurrency=1,
    provides=None,
    host=None,
    workspace="default",
    env_vars=None,
):
    cmd = [BIN]
    if host:
        cmd.extend(["--host", host])
    if workspace:
        cmd.extend(["--workspace", workspace])
    cmd.extend(
        [
            "worker",
            "--register",
            "--adapter",
            adapter,
            "--concurrency",
            str(concurrency),
        ]
    )
    if provides:
        for key, values in provides.items():
            cmd.extend(["--provides", ",".join(f"{key}:{v}" for v in values)])
    cmd.extend(modules)
    return subprocess.Popen(
        cmd, env=_build_env(env_vars), stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
