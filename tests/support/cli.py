import json
import os
import subprocess

_COFLUX_BIN = os.environ.get("COFLUX_BIN", "coflux")


def _build_env(env_vars=None):
    """Build a clean subprocess env, optionally with extra COFLUX_ variables.

    Keys like "logs_store_flush_interval" are translated to
    "COFLUX_LOGS_STORE_FLUSH_INTERVAL". PATH is always included.
    """
    env = {"PATH": os.environ["PATH"]}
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
    timeout=30,
    input=None,
):
    cmd = [_COFLUX_BIN]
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
        timeout=timeout,
        input=input,
    )


def submit(
    target,
    *arguments,
    idempotency_key=None,
    catalog=None,
    host=None,
    workspace="default",
):
    args = ["submit", "--no-wait"]
    if idempotency_key:
        args.extend(["--idempotency-key", idempotency_key])
    if catalog:
        args.extend(["--catalog", catalog])
    args.append(target)
    args.extend(arguments)
    result = _coflux(*args, host=host, workspace=workspace)
    return json.loads(result.stdout)


def runs_result(run_id, host=None, workspace="default"):
    result = _coflux("runs", "result", run_id, host=host, workspace=workspace)
    return json.loads(result.stdout)


def runs_inspect(run_id, host=None, workspace="default"):
    result = _coflux(
        "runs", "inspect", "--no-wait", run_id, host=host, workspace=workspace
    )
    return json.loads(result.stdout)


def runs_rerun(step_id, catalog=None, host=None, workspace="default"):
    args = ["runs", "rerun", "--no-wait"]
    if catalog:
        args.extend(["--catalog", catalog])
    args.append(step_id)
    result = _coflux(*args, host=host, workspace=workspace)
    return json.loads(result.stdout)


def runs_cancel(execution_id, host=None, workspace="default"):
    _coflux(
        "runs", "cancel", str(execution_id), host=host, workspace=workspace, output=None
    )


def queue(host=None, workspace="default"):
    result = _coflux("queue", host=host, workspace=workspace)
    return json.loads(result.stdout)


def workspaces_create(name, base=None, host=None, workspace="default"):
    args = ["workspaces", "create", name]
    if base is not None:
        args.extend(["--base", base])
    _coflux(*args, host=host, workspace=workspace, output=None)


def workspaces_pause(host=None, workspace="default"):
    _coflux("workspaces", "pause", host=host, workspace=workspace, output=None)


def workspaces_resume(host=None, workspace="default"):
    _coflux("workspaces", "resume", host=host, workspace=workspace, output=None)


def workspaces_archive(host=None, workspace="default"):
    _coflux("workspaces", "archive", host=host, workspace=workspace, output=None)


def manifests_register(*modules, adapter=None, host=None, workspace="default"):
    args = ["manifests"]
    if adapter:
        args.extend(["--adapter", adapter])
    args.append("register")
    args.extend(modules)
    _coflux(*args, host=host, workspace=workspace, output=None)


def manifests_discover(*modules, adapter=None, host=None, workspace="default"):
    args = ["manifests"]
    if adapter:
        args.extend(["--adapter", adapter])
    args.append("discover")
    args.extend(modules)
    result = _coflux(*args, host=host, workspace=workspace)
    return json.loads(result.stdout)


def manifests_archive(module, host=None, workspace="default"):
    _coflux("manifests", "archive", module, host=host, workspace=workspace, output=None)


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


def catalog_publish(path, value=None, asset_id=None, host=None, workspace="default"):
    """Publish a JSON ``value`` or an existing asset (``asset_id``) at a path."""
    args = ["catalog", "publish", path]
    if asset_id is not None:
        args.extend(["--asset", asset_id])
    else:
        args.append(json.dumps(value))
    result = _coflux(*args, host=host, workspace=workspace)
    return json.loads(result.stdout)


def catalog_get(ref, host=None, workspace="default"):
    """The version at ``path`` or ``path@n``, with its value, as JSON."""
    result = _coflux("catalog", "get", ref, host=host, workspace=workspace)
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


def inputs_inspect(input_id, host=None, workspace="default"):
    result = _coflux("inputs", "inspect", str(input_id), host=host, workspace=workspace)
    return json.loads(result.stdout)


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


def inputs_dismiss(input_id, host=None, workspace="default"):
    _coflux(
        "inputs",
        "dismiss",
        str(input_id),
        host=host,
        workspace=workspace,
        output=None,
    )


def logs_get(
    run_id,
    step_attempt=None,
    from_ts=None,
    host=None,
    workspace="default",
    json_output=True,
):
    args = ["logs", run_id]
    if step_attempt:
        args.append(step_attempt)
    if from_ts is not None:
        args.extend(["--from", str(from_ts)])
    result = _coflux(
        *args, host=host, workspace=workspace, output="json" if json_output else None
    )
    if json_output:
        return json.loads(result.stdout)
    return result.stdout


def logs_follow(run_id, host=None, workspace="default"):
    """Follow a run's logs, as a process that writes an entry a line as JSON."""
    cmd = [_COFLUX_BIN]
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
    accepts=None,
    process_dir=None,
    docker_image=None,
    adapter=None,
    concurrency=None,
    idle_timeout=None,
    env=None,
):
    """Build --set/--modules/--provides/--accepts args for pool create/update."""
    args = []
    if modules:
        args.extend(["--modules", ",".join(modules)])
    if provides:
        for key, values in provides.items():
            args.extend(["--provides", ",".join(f"{key}:{v}" for v in values)])
    if accepts:
        for key, values in accepts.items():
            args.extend(["--accepts", ",".join(f"{key}:{v}" for v in values)])
    if process_dir:
        args.extend(["--set", f"directory={process_dir}"])
    if docker_image:
        args.extend(["--set", f"image={docker_image}"])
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
    accepts=None,
    process_dir=None,
    docker_image=None,
    adapter=None,
    concurrency=None,
    idle_timeout=None,
    env=None,
    sets=(),
    host=None,
    workspace="default",
):
    args = ["pools", "create", name, "--type", type]
    args.extend(
        _pools_set_args(
            modules=modules,
            provides=provides,
            accepts=accepts,
            process_dir=process_dir,
            docker_image=docker_image,
            adapter=adapter,
            concurrency=concurrency,
            idle_timeout=idle_timeout,
            env=env,
        )
    )
    for field in sets:
        args.extend(["--set", field])
    _coflux(*args, host=host, workspace=workspace, output=None)


def pools_update(
    name,
    modules=None,
    provides=None,
    accepts=None,
    process_dir=None,
    docker_image=None,
    adapter=None,
    concurrency=None,
    idle_timeout=None,
    env=None,
    host=None,
    workspace="default",
):
    args = ["pools", "update", name]
    args.extend(
        _pools_set_args(
            modules=modules,
            provides=provides,
            accepts=accepts,
            process_dir=process_dir,
            docker_image=docker_image,
            adapter=adapter,
            concurrency=concurrency,
            idle_timeout=idle_timeout,
            env=env,
        )
    )
    _coflux(*args, host=host, workspace=workspace, output=None)


def pools_list(host=None, workspace="default"):
    result = _coflux("pools", "list", host=host, workspace=workspace)
    return json.loads(result.stdout)


def pools_get(name, host=None, workspace="default"):
    result = _coflux("pools", "get", name, host=host, workspace=workspace)
    return json.loads(result.stdout)


def pools_delete(name, host=None, workspace="default"):
    _coflux("pools", "delete", name, host=host, workspace=workspace, output=None)


def pools_launches(name, host=None, workspace="default"):
    result = _coflux("pools", "launches", name, host=host, workspace=workspace)
    return json.loads(result.stdout)


def pools_enable(name, host=None, workspace="default"):
    _coflux("pools", "enable", name, host=host, workspace=workspace, output=None)


def pools_disable(name, host=None, workspace="default"):
    _coflux("pools", "disable", name, host=host, workspace=workspace, output=None)


def pools_export(host=None, workspace="default"):
    result = _coflux("pools", "export", host=host, workspace=workspace, output=None)
    return result.stdout


def secrets_set(name, value, workspaces, host=None, workspace="default"):
    """Set a secret, with the value on stdin as a user would give it."""
    args = ["secrets", "set", name, "--workspaces", workspaces]
    _coflux(*args, host=host, workspace=workspace, output=None, input=value)


def secrets_list(host=None, workspace="default"):
    result = _coflux("secrets", "list", host=host, workspace=workspace)
    return json.loads(result.stdout)


def secrets_delete(name, workspaces, host=None, workspace="default"):
    args = ["secrets", "delete", name, "--workspaces", workspaces]
    _coflux(*args, host=host, workspace=workspace, output=None)


def pools_import(path, host=None, workspace="default"):
    _coflux(
        "pools",
        "import",
        str(path),
        "--yes",
        host=host,
        workspace=workspace,
        output=None,
    )


def worker(
    modules,
    adapter,
    concurrency=1,
    provides=None,
    accepts=None,
    host=None,
    workspace="default",
    env_vars=None,
    log_level=None,
):
    cmd = [_COFLUX_BIN]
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
    if log_level:
        cmd.extend(["--log-level", log_level])
    if provides:
        for key, values in provides.items():
            cmd.extend(["--provides", ",".join(f"{key}:{v}" for v in values)])
    if accepts:
        for key, values in accepts.items():
            cmd.extend(["--accepts", ",".join(f"{key}:{v}" for v in values)])
    cmd.extend(modules)
    return subprocess.Popen(
        cmd, env=_build_env(env_vars), stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
