"""Tests that the CLI enforces an execution's timeout between an adapter and
the engine: the timeout from the manifest reaches the CLI with the
execution, the CLI kills the executor when it runs out, and the engine
records the timeout.

The CLI's timer is tested in the CLI's own suite, and what the engine does
with a timed-out execution (retries, descendants) in the engine's.
"""

from support.manifest import workflow


def test_timeout_basic(worker):
    """An execution that outlasts its manifest's timeout is stopped, and the
    run's result is a timeout.
    """
    targets = [workflow("test", "slow", timeout=250)]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "slow")
        run_id = resp["runId"]

        # Receive the execution but don't complete it
        ctx.executor.next_execute()

        result = ctx.result(run_id)
        assert result["type"] == "timeout"
