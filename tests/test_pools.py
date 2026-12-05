"""Pools whose launchers start real workers.

A pool has the engine launch ``coflux worker`` when there's work for its
modules: the engine decides what to launch and with what, and the worker it
starts has to understand that, connect back, run the work and leave when
it's asked. These tests show the two agreeing, through the process launcher
(or a stand-in for the ECS API, on an engine that can't start processes)
and a stand-in for the Lambda API that runs the shipped handler.
"""

import json
import os
import subprocess
import time
from contextlib import contextmanager

import pytest
from support import cli
from support.ecs import FakeEcs
from support.executor import Executor
from support.helpers import ADAPTER_SCRIPT, poll_result
from support.lambda_fake import FakeLambda
from support.manifest import manifest, workflow

# Launcher-managed workers are slower to start than direct workers.
_LAUNCH_TIMEOUT = 30  # wait_connections: launcher startup + worker init
_EXEC_TIMEOUT = 15  # next_execute: execution dispatch after worker is ready
_RESULT_TIMEOUT = 15  # poll_result: result propagation


@contextmanager
def _fake_ecs(worker_dir):
    """A running stand-in for the ECS API (see support.ecs)."""
    cli_path = os.path.abspath(os.environ.get("COFLUX_BIN", "coflux"))
    fake = FakeEcs(cli_path, cwd=str(worker_dir))
    fake.start()
    try:
        yield fake
    finally:
        fake.close()


@pytest.fixture
def pool_env(engine, project_id, tmp_path, pool_launcher):
    """Provide helpers for pool-based tests.

    Sets up an Executor and manifest file, and yields a context dict
    with everything needed to configure a pool and interact with
    launched workers.
    """
    host = f"{project_id}.localhost:{engine.port}"
    worker_dir = tmp_path / "pool-worker"
    worker_dir.mkdir()
    socket_path = str(worker_dir / "executor.sock")
    manifest_path = str(worker_dir / "manifest.json")

    executor = Executor(socket_path)
    executor.start()

    env = {
        "host": host,
        "worker_dir": worker_dir,
        "socket_path": socket_path,
        "manifest_path": manifest_path,
        "executor": executor,
        "launcher": pool_launcher,
        "ecs": None,
    }
    try:
        if pool_launcher == "ecs":
            with _fake_ecs(worker_dir) as fake:
                yield {**env, "ecs": fake}
        else:
            yield env
    finally:
        executor.close()


def _adapter(pool_env):
    """The test adapter command, serving pool_env's manifest and socket."""
    return [
        "python3",
        ADAPTER_SCRIPT,
        "--manifest",
        pool_env["manifest_path"],
        "--socket",
        pool_env["socket_path"],
    ]


def _ecs_fields(fake):
    """The ``--set`` fields of a pool that the stand-in for ECS launches for."""
    return [
        f"cluster={fake.cluster}",
        "taskDefinition=worker-task",
        "region=us-east-1",
        f"endpoint={fake.endpoint}",
        *_AWS_CREDENTIALS,
        'subnets=["subnet-1", "subnet-2"]',
        "securityGroups=sg-1",
        "assignPublicIp=true",
    ]


_AWS_CREDENTIALS = [
    "credentialsSecrets.accessKeyId=aws-test-id",
    "credentialsSecrets.secretAccessKey=aws-test-key",
]


def _ecs_credentials(host):
    """Set the secrets that ``_AWS_CREDENTIALS`` names."""
    cli.secrets_set("aws-test-id", "AKIATEST", workspaces="*", host=host)
    cli.secrets_set("aws-test-key", "test-secret-key", workspaces="*", host=host)


def _create_pool(pool_env, pool_name, adapter=None, sets=(), **kwargs):
    """Create a pool whose workers are started in the worker directory, by
    the launcher the engine has.

    Extra keyword arguments are forwarded to ``cli.pools_create``.
    """
    host = pool_env["host"]
    if pool_env["launcher"] == "process":
        cli.pools_create(
            pool_name,
            type="process",
            process_dir=str(pool_env["worker_dir"]),
            adapter=adapter,
            sets=sets,
            host=host,
            **kwargs,
        )
    else:
        _ecs_credentials(host)
        cli.pools_create(
            pool_name,
            type="ecs",
            adapter=adapter,
            sets=[*_ecs_fields(pool_env["ecs"]), *sets],
            host=host,
            **kwargs,
        )


def _launcher_fields(pool_env):
    """What a pool made by ``_create_pool`` has that's its launcher's own."""
    if pool_env["launcher"] == "process":
        return {"type": "process", "directory": str(pool_env["worker_dir"])}
    return {"type": "ecs", "cluster": pool_env["ecs"].cluster}


def _setup_pool(
    pool_env, targets, modules=None, pool_name="test-pool", provides=None, **kwargs
):
    """Write manifest and create a pool.

    Creates the workspace (if needed) and configures a pool whose launcher
    starts a ``coflux worker`` pointing at the test adapter.
    Extra keyword arguments are forwarded to ``cli.pools_create``.
    """
    if modules is None:
        modules = ["test"]
    manifest_path = pool_env["manifest_path"]
    host = pool_env["host"]

    with open(manifest_path, "w") as f:
        json.dump(manifest(targets), f)

    adapter = _adapter(pool_env)

    _create_pool(
        pool_env,
        pool_name,
        adapter=adapter,
        modules=modules,
        provides=provides,
        **kwargs,
    )

    # Register manifests so the engine knows about the workflows
    adapter_str = ",".join(adapter)
    cli.manifests_register(*modules, adapter=adapter_str, host=host)


def _wait_for_worker(host, pool_name, predicate, timeout=30):
    """Poll the pool's launches until a worker satisfies the predicate."""
    deadline = time.time() + timeout
    workers = {}
    while time.time() < deadline:
        workers = cli.pools_workers(pool_name, host=host)
        for worker in workers.values():
            if predicate(worker):
                return worker
        time.sleep(0.5)
    raise TimeoutError(f"no worker matched within {timeout}s: {workers}")


class TestPoolLifecycle:
    def test_create_list_update_and_delete(self, pool_env):
        """A pool made with the CLI is listed, read, patched and deleted, with
        a patch keeping what it doesn't name."""
        host = pool_env["host"]
        _create_pool(
            pool_env,
            "test-pool",
            adapter=_adapter(pool_env),
            modules=["test"],
            env={"KEEP": "kept"},
        )
        assert "test-pool" in cli.pools_list(host=host)

        cli.pools_update("test-pool", concurrency=8, env={"EXTRA": "val"}, host=host)

        pool = cli.pools_get("test-pool", host=host)
        assert pool["modules"] == ["test"]
        assert pool["launcher"]["concurrency"] == 8
        assert pool["launcher"]["env"] == {"KEEP": "kept", "EXTRA": "val"}
        assert pool["launcher"]["adapter"] == _adapter(pool_env)
        assert _launcher_fields(pool_env).items() <= pool["launcher"].items()

        cli.pools_delete("test-pool", host=host)
        assert "test-pool" not in cli.pools_list(host=host)

    def test_check(self, pool_env):
        """A pool's check asks its launcher whether it could launch a worker,
        without launching one, and one that couldn't fails as a launch would.
        It's made as a pool is saved, too, and one that fails isn't."""
        host = pool_env["host"]
        _create_pool(
            pool_env, "test-pool", adapter=_adapter(pool_env), modules=["test"]
        )
        check = cli.pools_check("test-pool", host=host)
        assert check["ok"] is True, check
        assert check["detail"]
        assert cli.pools_workers("test-pool", host=host) == {}

        def create(check):
            if pool_env["launcher"] == "process":
                cli.pools_create(
                    "broken",
                    type="process",
                    process_dir="/nonexistent",
                    check=check,
                    host=host,
                )
                return "launch_process_failed"
            _create_pool(pool_env, "broken", sets=["cluster=missing"], check=check)
            return "launch_cluster_not_found"

        with pytest.raises(subprocess.CalledProcessError) as refused:
            create(check=True)
        assert "pool 'broken' wouldn't launch" in refused.value.stderr
        assert "broken" not in cli.pools_list(host=host)
        error = create(check=False)
        check = cli.pools_check("broken", host=host)
        assert check["ok"] is False
        assert check["error"] == error


class TestLaunchedWorkers:
    def test_auto_launch_worker(self, pool_env):
        """A run for a pool's module has the engine launch a worker, which
        connects back, runs it and returns its result."""
        host = pool_env["host"]
        executor = pool_env["executor"]
        targets = [workflow("test", "greet", parameters=["name"])]
        _setup_pool(pool_env, targets)

        resp = cli.submit("test/greet", '"world"', host=host)

        # The launched worker's adapter connects to the executor.
        executor.wait_connections(1, timeout=_LAUNCH_TIMEOUT)

        ex = executor.next_execute(timeout=_EXEC_TIMEOUT)
        assert ex.target == "greet"
        assert ex.arguments[0]["value"] == "world"
        ex.conn.complete(ex.execution_id, value="hello world")

        result = poll_result(resp["runId"], host, timeout=_RESULT_TIMEOUT)
        assert result["type"] == "value"
        assert result["value"]["data"] == "hello world"

    def test_idle_timeout_stops_worker(self, pool_env):
        """A worker idle for its pool's timeout is asked to stop, leaves, and
        is recorded as stopped cleanly.

        The timeout is milliseconds all the way through: a value misread as
        seconds would keep this worker for the best part of an hour.
        """
        host = pool_env["host"]
        executor = pool_env["executor"]
        targets = [workflow("test", "greet", parameters=["name"])]
        # A real wait: the engine's timer, and the worker acting on it, are
        # what's under test. Two seconds tells milliseconds from seconds.
        _setup_pool(pool_env, targets, pool_name="brief-pool", idle_timeout="2s")
        assert cli.pools_get("brief-pool", host=host)["idleTimeoutMs"] == 2000

        resp = cli.submit("test/greet", '"one"', host=host)
        executor.wait_connections(1, timeout=_LAUNCH_TIMEOUT)
        ex = executor.next_execute(timeout=_EXEC_TIMEOUT)
        ex.conn.complete(ex.execution_id, value="one")
        poll_result(resp["runId"], host, timeout=_RESULT_TIMEOUT)

        worker = _wait_for_worker(
            host, "brief-pool", lambda w: w["stoppedAt"] is not None, timeout=20
        )
        assert worker["stoppingAt"] is not None
        assert worker["stopError"] is None
        assert worker["error"] is None


class TestPoolModules:
    def test_no_modules_hosts_everything(self, pool_env):
        """A pool without modules launches for any module, and its worker is
        started with --all-modules, so that one worker hosts them all."""
        host = pool_env["host"]
        executor = pool_env["executor"]
        targets = [
            workflow("module_a", "job_a"),
            workflow("module_b", "job_b"),
        ]
        _setup_pool(pool_env, targets, modules=[])

        assert cli.pools_get("test-pool", host=host)["modules"] == []

        resp_a = cli.submit("module_a/job_a", host=host)
        executor.wait_connections(1, timeout=_LAUNCH_TIMEOUT)

        ex_a = executor.next_execute(timeout=_EXEC_TIMEOUT)
        assert ex_a.target == "job_a"
        ex_a.conn.complete(ex_a.execution_id, value="from_a")

        result_a = poll_result(resp_a["runId"], host, timeout=_RESULT_TIMEOUT)
        assert result_a["value"]["data"] == "from_a"

        resp_b = cli.submit("module_b/job_b", host=host)
        ex_b = executor.next_execute(timeout=_EXEC_TIMEOUT)
        assert ex_b.target == "job_b"
        ex_b.conn.complete(ex_b.execution_id, value="from_b")

        result_b = poll_result(resp_b["runId"], host, timeout=_RESULT_TIMEOUT)
        assert result_b["value"]["data"] == "from_b"

        workers = cli.pools_workers("test-pool", host=host)
        assert len(workers) == 1


class TestPoolSecrets:
    def test_secret_env_reaches_worker(self, pool_env):
        """A secret named in envSecrets is in the launched worker's
        environment, and its value shows up nowhere a pool is described."""
        host = pool_env["host"]
        worker_dir = pool_env["worker_dir"]
        executor = pool_env["executor"]
        seen = worker_dir / "seen"
        seen.mkdir()
        wrapper_script = str(worker_dir / "secret_wrapper.py")
        manifest_path = pool_env["manifest_path"]
        socket_path = pool_env["socket_path"]

        # Records what each adapter process was given, in a file of its own
        # named for its command, before starting the adapter. `manifests
        # register` runs it too, to discover, outside any worker; only the
        # launched worker runs it to execute.
        with open(wrapper_script, "w") as f:
            f.write(
                "import os, sys, subprocess\n"
                f"name = os.path.join({str(seen)!r}, f'{{sys.argv[-1]}}.{{os.getpid()}}')\n"
                "with open(name + '.partial', 'w') as f:\n"
                "    f.write(os.environ.get('TEST_SECRET', ''))\n"
                "os.replace(name + '.partial', name)\n"
                "result = subprocess.run(\n"
                f"    ['python3', {ADAPTER_SCRIPT!r}] + sys.argv[1:],\n"
                "    stdin=sys.stdin, stdout=sys.stdout, stderr=sys.stderr\n"
                ")\n"
                "sys.exit(result.returncode)\n"
            )

        with open(manifest_path, "w") as f:
            json.dump(manifest([workflow("test", "check_env")]), f)

        adapter = [
            "python3",
            wrapper_script,
            "--manifest",
            manifest_path,
            "--socket",
            socket_path,
        ]

        # Set for the current workspace, which is where the pool is.
        cli.secrets_set("api-key", "s3cr3t-value", workspaces="default", host=host)

        _create_pool(
            pool_env,
            "secret-pool",
            adapter=adapter,
            modules=["test"],
            sets=["envSecrets.TEST_SECRET=api-key"],
        )
        cli.manifests_register("test", adapter=",".join(adapter), host=host)

        resp = cli.submit("test/check_env", host=host)
        executor.wait_connections(1, timeout=_LAUNCH_TIMEOUT)

        # A connection means at least one process has started to execute.
        given = {
            path.name: path.read_text()
            for path in seen.glob("execute.*")
            if not path.name.endswith(".partial")
        }
        assert given, "no adapter process started to execute"
        assert set(given.values()) == {"s3cr3t-value"}, given

        ex = executor.next_execute(timeout=_EXEC_TIMEOUT)
        ex.conn.complete(ex.execution_id, value="ok")
        poll_result(resp["runId"], host, timeout=_RESULT_TIMEOUT)

        pool = cli.pools_get("secret-pool", host=host)
        assert pool["launcher"]["envSecrets"] == {"TEST_SECRET": "api-key"}
        assert "s3cr3t-value" not in json.dumps(pool)
        assert "s3cr3t-value" not in cli.pools_export(host=host)

        pool = cli.pools_get("secret-pool", host=host)
        assert pool["launcher"]["envSecrets"] == {"TEST_SECRET": "api-key"}
        assert "s3cr3t-value" not in json.dumps(pool)
        assert "s3cr3t-value" not in cli.pools_export(host=host)


# ---------------------------------------------------------------------------
# Lambda launcher


@pytest.fixture
def lambda_env(pool_env):
    """A pool environment with a stand-in for the Lambda API, which runs the
    reference handler (see support.lambda_fake)."""
    cli_path = os.path.abspath(os.environ.get("COFLUX_BIN", "coflux"))
    fake = FakeLambda(cli_path, cwd=str(pool_env["worker_dir"]))
    fake.start()
    try:
        yield {**pool_env, "lambda": fake}
    finally:
        fake.close()


def _setup_lambda_pool(
    lambda_env, targets, modules=None, pool_name="lambda-pool", sets=()
):
    """Write the manifest and create a Lambda pool pointed at the fake API.

    ``sets`` are extra ``--set`` fields; a later one overrides a default.
    """
    modules = modules or ["test"]
    host = lambda_env["host"]
    fake = lambda_env["lambda"]

    with open(lambda_env["manifest_path"], "w") as f:
        json.dump(manifest(targets), f)

    adapter = _adapter(lambda_env)
    fields = [
        f"function={fake.function_name}",
        "region=us-east-1",
        f"endpoint={fake.endpoint}",
        *_AWS_CREDENTIALS,
        f"adapter={json.dumps(adapter)}",
        *sets,
    ]
    _ecs_credentials(host)

    args = ["pools", "create", pool_name, "--type", "lambda"]
    for field in fields:
        args.extend(["--set", field])
    args.extend(["--modules", ",".join(modules)])
    cli._coflux(*args, host=host, output=None)

    cli.manifests_register(*modules, adapter=",".join(adapter), host=host)


class TestLambdaLauncher:
    def test_runs_worker_as_invocation(self, lambda_env):
        """A worker is a synchronous invocation of the pool's function, with
        the modules and connection details as its payload, in a signed
        request. It takes one execution and leaves, and the invocation
        returning is what says it has gone."""
        host = lambda_env["host"]
        executor = lambda_env["executor"]
        fake = lambda_env["lambda"]
        targets = [workflow("test", "greet", parameters=["name"])]
        _setup_lambda_pool(lambda_env, targets)

        resp = cli.submit("test/greet", '"world"', host=host)
        executor.wait_connections(1, timeout=_LAUNCH_TIMEOUT)
        ex = executor.next_execute(timeout=_EXEC_TIMEOUT)
        assert ex.arguments[0]["value"] == "world"
        ex.conn.complete(ex.execution_id, value="hello world")
        result = poll_result(resp["runId"], host, timeout=_RESULT_TIMEOUT)
        assert result["value"]["data"] == "hello world"

        # Asked for as the pool's saved, to check it, and again to launch.
        configurations = fake.requests_for("configuration")
        assert [c["method"] for c in configurations] == ["GET", "GET"]

        [invoke] = fake.requests_for("invocations")
        headers = invoke["headers"]
        assert headers["x-amz-invocation-type"] == "RequestResponse"
        assert headers["x-amz-log-type"] == "Tail"
        authorization = headers["authorization"]
        assert authorization.startswith("AWS4-HMAC-SHA256 Credential=AKIATEST/")
        assert "/us-east-1/lambda/aws4_request" in authorization

        event = invoke["body"]
        assert event["args"] == ["test"]
        assert event["env"]["COFLUX_HOST"] == host
        assert event["env"]["COFLUX_WORKSPACE"] == "default"
        assert event["env"]["COFLUX_SESSION"]
        # One execution at a time, unless the pool says otherwise.
        assert event["env"]["COFLUX_WORKER_CONCURRENCY"] == "1"

        worker = _wait_for_worker(
            host, "lambda-pool", lambda w: w["deactivatedAt"] is not None
        )
        assert worker["executions"] == 1
        assert worker["error"] is None
        assert worker["stopError"] is None
        assert fake.running() == []
