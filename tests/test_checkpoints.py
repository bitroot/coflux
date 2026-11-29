"""End-to-end tests for checkpoints.

These check that the CLI carries checkpoint messages between an adapter and
the engine in both directions: writes and resets going out as
``checkpoint_update``, and what a step has kept coming back with the next
attempt's ``execute``. The engine's decisions about checkpoints are tested in
the engine's own suite, and the CLI's (throttling writes, flushing them before
an execution ends) in its own.
"""

from support.manifest import workflow


def values(ex):
    """Plain {name: value} from an execute message's checkpoint payload."""
    return {name: value.get("value") for name, value in (ex.checkpoints or {}).items()}


def test_carried_across_suspend(worker):
    """Checkpoints written before suspending reach the successor, and a reset name is gone for the attempt after.

    The second write lands within the CLI's throttling window, so it reaches
    the engine through the flush before the suspension.
    """
    targets = [workflow("test", "poller")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "poller")

        ex0 = ctx.executor.next_execute()
        assert values(ex0) == {}
        ex0.conn.checkpoint_set(ex0.execution_id, cursor=4, batch="a")
        ex0.conn.checkpoint_set(ex0.execution_id, cursor=5)
        ex0.conn.suspend(ex0.execution_id)

        ex1 = ctx.executor.next_execute()
        assert ex1.execution_id != ex0.execution_id
        assert values(ex1) == {"cursor": 5, "batch": "a"}
        ex1.conn.checkpoint_reset(ex1.execution_id, "cursor")
        ex1.conn.suspend(ex1.execution_id)

        ex2 = ctx.executor.next_execute()
        assert values(ex2) == {"batch": "a"}
        ex2.conn.complete(ex2.execution_id, value="done")
        assert ctx.result(resp["runId"])["value"]["data"] == "done"
