"""Tests for a project on hold, and for the limits a project can be given.

Both are settings of the engine, so each test has an engine of its own.
"""

import subprocess
import time
import uuid
from contextlib import contextmanager

import pytest
from support import cli, protocol
from support.engine import ManagedEngine
from support.helpers import ADAPTER_SCRIPT, managed_worker, poll_result
from support.manifest import task, workflow


@contextmanager
def _engine(tmp_path, **settings):
    """An engine with these settings, and a project on it. Yields
    ``(engine, host)``."""
    engine = ManagedEngine(str(tmp_path / "data"), extra_env=settings)
    engine.start()
    host = f"test-{uuid.uuid4().hex[:12]}.localhost:{engine.port}"
    try:
        cli.workspaces_create("default", host=host)
        yield engine, host
    finally:
        engine.stop()


def _restart(engine, **settings):
    """Start the engine again on the same data, with other settings."""
    engine.stop()
    engine._extra_env = settings
    engine.start()


def _eventually(fn, timeout=20):
    """What ``fn`` returns, once it stops raising."""
    deadline = time.time() + timeout
    while True:
        try:
            return fn()
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(0.2)


def _submit_child(ex, target):
    """Have an execution submit a task, giving the adapter's whole reply."""
    return ex.conn._request(
        protocol.submit_execution_request(None, ex.execution_id, "test", target, [])
    )


def test_a_project_on_hold_finishes_what_it_has_and_starts_nothing(tmp_path):
    """On hold, a run that's under way can finish, and what it submits waits.
    No new run is taken, and nothing waiting is given to a worker until the
    hold is lifted."""
    targets = [workflow("test", "parent"), task("test", "child")]

    with (
        _engine(tmp_path) as (engine, host),
        managed_worker(targets, host, tmp_path / "worker", concurrency=2) as executor,
    ):
        run_id = cli.submit("test/parent", host=host)["runId"]
        parent = executor.next_execute()

        _restart(engine, COFLUX_HOLD="maintenance")

        # Once the worker is back, what's running can still submit a step.
        def submitted():
            return _submit_child(parent, "child")["result"]["execution_id"]

        child = _eventually(submitted)
        with pytest.raises(TimeoutError):
            executor.next_execute(timeout=3)

        # It says why it's waiting.
        assert cli.queue(host=host)[child]["dependencies"] == [
            {"type": "hold", "reason": "maintenance"}
        ]

        # Nothing new is taken, and why is said.
        with pytest.raises(subprocess.CalledProcessError) as refused:
            cli.submit("test/parent", host=host)
        assert "held" in refused.value.stderr
        assert "maintenance" in refused.value.stderr
        with pytest.raises(subprocess.CalledProcessError) as refused:
            cli.runs_rerun(f"{run_id}:1", host=host)
        assert "held" in refused.value.stderr

        # What was running finishes.
        parent.conn.complete(parent.execution_id, value="done")
        assert poll_result(run_id, host, timeout=10)["value"]["data"] == "done"

        _restart(engine)

        # What was waiting is given out, and runs are taken again.
        ex = executor.next_execute(timeout=20)
        assert ex.execution_id == child
        ex.conn.complete(ex.execution_id, value=1)
        cli.submit("test/parent", host=host)
        assert executor.next_execute().target == "parent"


def test_limits_refuse_what_would_be_past_them(tmp_path):
    """A run can only have so many steps, and only so much can wait for a
    worker. What asks for more is told which limit it was."""
    targets = [workflow("test", "parent"), task("test", "child")]
    limits = {"COFLUX_MAX_RUN_STEPS": "2", "COFLUX_MAX_QUEUED": "2"}

    # The worker runs one thing at a time, so everything else waits.
    with (
        _engine(tmp_path, **limits) as (_, host),
        managed_worker(targets, host, tmp_path / "worker") as executor,
    ):
        cli.submit("test/parent", host=host)
        parent = executor.next_execute()

        assert _submit_child(parent, "child")["result"]["execution_id"]
        refused = _submit_child(parent, "child")["error"]["message"]
        assert "limit_exceeded" in refused
        assert "runSteps" in refused

        # With that step, as much is waiting as may be.
        cli.submit("test/parent", host=host)
        with pytest.raises(subprocess.CalledProcessError) as full:
            cli.submit("test/parent", host=host)
        assert "limit_exceeded" in full.value.stderr
        assert "queued" in full.value.stderr


def test_a_worker_past_the_limit_is_refused_and_keeps_trying(tmp_path):
    """Only so many workers can be connected. One more is told why it was
    refused, once, and carries on trying."""
    targets = [workflow("test", "parent")]

    with (
        _engine(tmp_path, COFLUX_MAX_WORKERS="1") as (_, host),
        managed_worker(targets, host, tmp_path / "worker"),
    ):
        manifest_path = tmp_path / "worker" / "manifest.json"
        socket_path = tmp_path / "spare.sock"
        adapter = f"python3,{ADAPTER_SCRIPT},--manifest,{manifest_path},--socket,{socket_path}"
        spare = cli.worker(["test"], adapter, host=host, log_level="debug")
        try:
            time.sleep(5)
            assert spare.poll() is None
        finally:
            spare.terminate()
            _, stderr = spare.communicate(timeout=10)
        log = stderr.decode()
        assert "the engine refused the connection" in log
        assert "limit_exceeded" in log
        # Said once, however often it's refused.
        assert log.count("and will be tried again") == 1
