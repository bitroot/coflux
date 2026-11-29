"""The CLI and a worker against an engine that requires authentication.

Everything else in the suite runs with authentication off. Here the engine
requires a token: the CLI has to send one, the tokens it makes with
``coflux tokens`` have to be ones the engine takes, and a worker given one
has to be let in, run work and report it, or be turned away if the token
isn't good.
"""

import json
import signal
import subprocess
import time
import uuid
from contextlib import contextmanager

import pytest
from support import cli
from support.engine import SUPER_TOKEN, ManagedEngine
from support.executor import Executor
from support.helpers import ADAPTER_SCRIPT
from support.manifest import manifest, workflow


@pytest.fixture(scope="module")
def auth_engine(tmp_path_factory):
    """An engine that requires a token for everything."""
    engine = ManagedEngine(
        str(tmp_path_factory.mktemp("auth-engine")),
        extra_env={"COFLUX_REQUIRE_AUTH": "true"},
    )
    engine.start()
    yield engine
    engine.stop()


@pytest.fixture
def host(auth_engine):
    return f"auth-{uuid.uuid4().hex[:12]}.localhost:{auth_engine.port}"


def _coflux(*args, token, host, output=None):
    """Run the CLI with ``token`` (as ``COFLUX_TOKEN``), giving its stdout."""
    env_vars = {"token": token} if token else None
    return cli._coflux(*args, host=host, output=output, env_vars=env_vars).stdout


def _create_token(host, name, workspaces):
    """A service token made with the super token, and its id."""
    created = _coflux(
        "tokens",
        "create",
        "--name",
        name,
        "--workspaces",
        workspaces,
        token=SUPER_TOKEN,
        host=host,
    )
    [token] = [
        line.removeprefix("Token: ")
        for line in created.splitlines()
        if line.startswith("Token: ")
    ]
    listed = _coflux("tokens", "list", token=SUPER_TOKEN, host=host)
    [token_id] = [
        line.split()[0] for line in listed.splitlines() if line.split()[1:2] == [name]
    ]
    return token, token_id


def _poll_result(run_id, token, host, timeout=15):
    """The run's result, read with ``token``, once it has one."""
    deadline = time.time() + timeout
    while True:
        try:
            result = _coflux(
                "runs", "result", run_id, token=token, host=host, output="json"
            )
            return json.loads(result)
        except subprocess.CalledProcessError:
            if time.time() > deadline:
                raise
            time.sleep(0.1)


def _write_manifest(worker_dir, targets):
    worker_dir.mkdir(exist_ok=True)
    path = worker_dir / "manifest.json"
    path.write_text(json.dumps(manifest(targets)))
    return path


def _start_worker(host, adapter, token):
    return cli.worker(
        ["test"],
        adapter,
        host=host,
        env_vars={"token": token, "logs_flush_interval": "0s"},
    )


@contextmanager
def _worker(targets, host, worker_dir, token):
    """A worker started with ``token``, serving the stand-in adapter. Yields
    the Executor its adapter connects to."""
    manifest_path = _write_manifest(worker_dir, targets)
    socket_path = str(worker_dir / "executor.sock")
    executor = Executor(socket_path)
    executor.start()
    adapter = (
        f"python3,{ADAPTER_SCRIPT},--manifest,{manifest_path},--socket,{socket_path}"
    )
    proc = _start_worker(host, adapter, token)
    try:
        try:
            executor.wait_connections(1, timeout=15)
        except (OSError, TimeoutError) as e:
            proc.kill()
            raise OSError(f"{e}\n{proc.communicate()[1].decode()}") from None
        yield executor
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        executor.close()


def test_the_cli_without_a_token_is_refused_and_told_how_to_give_one(host):
    """Without a token, the CLI is refused, and says how to authenticate."""
    with pytest.raises(subprocess.CalledProcessError) as refused:
        _coflux("workspaces", "list", token=None, host=host)
    assert "unauthorized" in refused.value.stderr
    assert "no token was sent" in refused.value.stderr
    assert "--token" in refused.value.stderr


def test_a_worker_with_a_service_token_runs_work(host, tmp_path):
    """A service token made with the CLI lets a worker connect and run a
    workflow, and lets the CLI submit it and read its result."""
    _coflux("workspaces", "create", "default", token=SUPER_TOKEN, host=host)
    token, _ = _create_token(host, "ci", "default")

    targets = [workflow("test", "greet", parameters=["name"])]
    with _worker(targets, host, tmp_path / "worker", token) as executor:
        submitted = _coflux(
            "submit",
            "--no-wait",
            "test/greet",
            '"world"',
            token=token,
            host=host,
            output="json",
        )
        run_id = json.loads(submitted)["runId"]

        ex = executor.next_execute()
        assert ex.arguments[0]["value"] == "world"
        ex.conn.complete(ex.execution_id, value="hello world")

        result = _poll_result(run_id, token, host)
        assert result["value"]["data"] == "hello world"


def test_a_worker_with_a_bad_token_is_refused(host, tmp_path):
    """A worker whose token is wrong, or has been revoked, is refused and
    stops, saying so."""
    _coflux("workspaces", "create", "default", token=SUPER_TOKEN, host=host)
    revoked, token_id = _create_token(host, "ci", "default")
    _coflux("tokens", "revoke", token_id, token=SUPER_TOKEN, host=host)

    manifest_path = _write_manifest(tmp_path / "worker", [workflow("test", "greet")])
    adapter = f"python3,{ADAPTER_SCRIPT},--manifest,{manifest_path}"
    for token in ["not-a-token", revoked]:
        proc = _start_worker(host, adapter, token)
        try:
            _, stderr = proc.communicate(timeout=15)
        finally:
            proc.kill()
        assert proc.returncode != 0
        assert "unauthorized" in stderr.decode()
