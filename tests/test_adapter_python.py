"""Smoke tests: the real engine, the real CLI and the real Python adapter.

Everywhere else one side is a stand-in: the rest of this suite replaces the
adapter with a shim, and the conformance kit (``adapters/conformance``)
replaces the CLI and the engine with a driver. These are the only tests where
all three real components meet, so they check what a user sees through the
CLI — a run's result and its logs — for the basics: a value, an error, a
child awaited, a checkpoint carried across a suspension, a stream produced
and consumed, and an asset.

The workflows are in the Python adapter's conformance fixture project
(``conformance.smoke``), run from a source checkout of the adapter.
"""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from support import cli
from support.helpers import poll_result

_REPO = Path(__file__).resolve().parents[1]
_ADAPTER_SOURCE = _REPO / "adapters" / "python"
_FIXTURE = _ADAPTER_SOURCE / "conformance"


class RealWorker:
    def __init__(self, host, proc):
        self.host = host
        self.proc = proc

    def run(self, target, *arguments, timeout=30):
        """Submit a workflow and return its result, as ``runs result`` shows it."""
        run_id = cli.submit(f"conformance.smoke/{target}", *arguments, host=self.host)[
            "runId"
        ]
        return run_id, poll_result(
            run_id, self.host, timeout=timeout, interval=0.05, max_interval=0.5
        )

    def logs(self, run_id, count, timeout=10):
        """The run's log entries, once there are at least ``count``."""
        deadline = time.time() + timeout
        while True:
            entries = cli.logs_get(run_id, host=self.host).get("logs", [])
            if len(entries) >= count or time.time() > deadline:
                return entries
            time.sleep(0.1)


def _wait_for_workflows(host, proc, timeout=30):
    """Wait until the worker has discovered and registered the workflows."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"worker exited:\n{proc.stderr.read().decode()}")
        try:
            manifests = cli.manifests_inspect(host=host)
        except subprocess.CalledProcessError:
            manifests = {}
        if "conformance.smoke" in str(manifests):
            return
        time.sleep(0.1)
    raise TimeoutError("the worker didn't register the smoke workflows")


@pytest.fixture
def real_worker(engine, project_id):
    """A worker running the real Python adapter from this checkout.

    The adapter is ``python -S -m coflux`` with the checkout on ``PYTHONPATH``,
    started in the fixture project's directory so that its modules import.
    """
    host = f"{project_id}.localhost:{engine.port}"
    try:
        cli.workspaces_create("default", host=host)
    except subprocess.CalledProcessError:
        pass  # already there
    env = {
        "PATH": os.environ["PATH"],
        "PYTHONPATH": str(_ADAPTER_SOURCE),
        "COFLUX_LOGS_FLUSH_INTERVAL": "0s",
    }
    if "GOCOVERDIR" in os.environ:
        env["GOCOVERDIR"] = os.environ["GOCOVERDIR"]
    proc = subprocess.Popen(
        [
            cli.BIN,
            "--host",
            host,
            "--workspace",
            "default",
            "worker",
            "--register",
            "--adapter",
            # Without site-packages, so that a copy of the adapter installed in
            # this interpreter can't stand in for the one in the tree. The
            # adapter needs nothing beyond the standard library.
            f"{sys.executable},-S,-m,coflux",
            "--concurrency",
            "4",
            "conformance",
        ],
        cwd=_FIXTURE,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_for_workflows(host, proc)
        yield RealWorker(host, proc)
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def test_a_workflow_returns_a_value_and_logs(real_worker):
    run_id, result = real_worker.run("greet", '"joe"')
    assert result["type"] == "value", result
    assert result["value"]["data"] == "hello joe"
    entries = real_worker.logs(run_id, 2)
    messages = {e.get("template") for e in entries}
    # A print, captured, and a structured log with its value.
    assert "greeting joe" in messages, entries
    assert "greeted {name}" in messages, entries
    structured = next(e for e in entries if e.get("template") == "greeted {name}")
    assert structured["values"]["name"]["data"] == "joe"


def test_a_workflow_that_raises_reports_the_error(real_worker):
    _run_id, result = real_worker.run("explode")
    assert result["type"] == "error", result
    error = result["error"]
    assert error["type"] == "builtins.ValueError"
    assert error["message"] == "kaboom"
    assert any(frame["file"].endswith("smoke.py") for frame in error["frames"]), error


def test_a_workflow_awaits_a_child(real_worker):
    _run_id, result = real_worker.run("double_child", "21")
    assert result["type"] == "value", result
    assert result["value"]["data"] == 42


def test_a_checkpoint_is_carried_across_a_suspension(real_worker):
    _run_id, result = real_worker.run("resume_count")
    assert result["type"] == "value", result
    # The first attempt counted 1 and suspended; the second read it back.
    assert result["value"]["data"] == 2


def test_a_stream_is_produced_by_one_task_and_consumed_by_another(real_worker):
    _run_id, result = real_worker.run("stream_items", "4")
    assert result["type"] == "value", result
    assert result["value"]["data"] == [0, 1, 2, 3]


def test_a_workflow_returns_an_asset(real_worker):
    _run_id, result = real_worker.run("bundle")
    assert result["type"] == "value", result
    (reference,) = result["value"]["references"]
    asset = reference["asset"]
    assert asset["name"] == "greeting"
    assert asset["totalCount"] == 1
    assert asset["totalSize"] == len("hello")
