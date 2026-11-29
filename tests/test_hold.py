"""A project on hold, and the limits a project can be given.

Both are settings given to the engine process in its environment, so each
test starts an engine of its own with them, and reads what comes back
through the CLI and a worker: that the settings reach the engine, and that
its refusals reach whoever asked, saying why.
"""

import json
import subprocess
import uuid
from contextlib import contextmanager

import pytest
from support import cli, protocol
from support.engine import ManagedEngine
from support.helpers import ADAPTER_SCRIPT, managed_worker
from support.manifest import manifest, task, workflow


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


def _submit_child(ex, target):
    """Have an execution submit a task, giving the adapter's whole reply."""
    return ex.conn._request(
        protocol.submit_execution_request(None, ex.execution_id, "test", target, [])
    )


def test_a_project_on_hold_starts_nothing_and_says_why(tmp_path):
    """An engine started on hold refuses new runs and re-runs, and shows what
    was waiting as held, giving the reason it was started with."""
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest([workflow("test", "parent")])))
    adapter = f"python3,{ADAPTER_SCRIPT},--manifest,{manifest_path}"

    with _engine(tmp_path) as (engine, host):
        cli.manifests_register("test", adapter=adapter, host=host)
        # No worker hosts it, so it's still waiting when the hold begins.
        run_id = cli.submit("test/parent", host=host)["runId"]
        [waiting] = cli.queue(host=host)

        _restart(engine, COFLUX_HOLD="maintenance")

        assert cli.queue(host=host)[waiting]["dependencies"] == [
            {"type": "hold", "reason": "maintenance"}
        ]
        with pytest.raises(subprocess.CalledProcessError) as refused:
            cli.submit("test/parent", host=host)
        assert "held" in refused.value.stderr
        assert "maintenance" in refused.value.stderr
        with pytest.raises(subprocess.CalledProcessError) as refused:
            cli.runs_rerun(f"{run_id}:1", host=host)
        assert "held" in refused.value.stderr


def test_limits_refuse_what_would_be_past_them(tmp_path):
    """What would take a run past its step limit, or the queue past its limit,
    is refused, saying which limit it was."""
    targets = [workflow("test", "parent"), task("test", "child")]
    limits = {"COFLUX_MAX_RUN_STEPS": "2", "COFLUX_MAX_QUEUED": "2"}

    # The worker runs one thing at a time, so everything else waits.
    with (
        _engine(tmp_path, **limits) as (_, host),
        managed_worker(targets, host, tmp_path / "worker") as executor,
    ):
        cli.submit("test/parent", host=host)
        parent = executor.next_execute()

        # Reaches the adapter as an error naming the limit.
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

        # Run what was let in, so the worker has nothing to wait for as it stops.
        parent.conn.complete(parent.execution_id, value=None)
        for _ in range(2):
            ex = executor.next_execute()
            ex.conn.complete(ex.execution_id, value=None)
