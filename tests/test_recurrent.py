"""Tests that the CLI carries recurrent tasks between an adapter and the
engine: a result of ``None``, as the CLI sends it, is what the engine takes
as going round again.

When a recurrent task goes round and when it stops is tested in the engine's
own suite.
"""

from support.manifest import task, workflow


def test_recurrent_execution(worker):
    """A recurrent child task that returns ``None`` is run again, by a new
    execution.
    """
    targets = [
        workflow("test", "main"),
        task("test", "ticker"),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        # Submit a recurrent child task
        ex0.conn.submit_task(ex0.execution_id, "test", "ticker", [], recurrent=True)

        first = ctx.executor.next_execute()
        first.conn.complete(first.execution_id, value=None)

        second = ctx.executor.next_execute()
        assert second.target == "ticker"
        assert second.execution_id != first.execution_id
        # A value ends it, so nothing is left running.
        second.conn.complete(second.execution_id, value="stopped")

        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"
