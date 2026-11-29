"""End-to-end tests for select.

These check that the CLI carries a select over several kinds of handle
between an adapter and the engine in both directions, including one that
suspends and the successor that resumes it. The engine's decisions about
select are tested in the engine's own suite, and the CLI's in its own.
"""

import time

from support import protocol
from support.manifest import task, workflow


def test_suspended_select_wakes_on_any_handle(worker):
    """A select that suspends on an input and a child resumes when the child finishes, though the input is unanswered.

    The successor's select over the same handles names the child as the
    winner, by its place among them.
    """
    targets = [workflow("test", "main"), task("test", "child")]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        ex = ctx.executor.next_execute()

        input_id = ex.conn.submit_input(ex.execution_id, "Or answer this")
        child = ex.conn.submit_task(ex.execution_id, "test", "child", [])

        msg = protocol.select_request(
            None,
            ex.execution_id,
            [protocol.input_handle(input_id), protocol.execution_handle(child)],
            timeout_ms=0,
            suspend=True,
        )
        msg["id"] = 999
        ex.conn.send(msg)

        successor = f"{resp['stepId']}:2"
        deadline = time.time() + 10
        while successor not in ctx.queue():
            assert time.time() < deadline, "successor never queued"
            time.sleep(0.05)

        child_ex = ctx.executor.next_execute()
        assert child_ex.target == "child"
        child_ex.conn.complete(child_ex.execution_id, value="child done")

        resumed = ctx.executor.next_execute()
        assert resumed.execution_id == successor
        result = resumed.conn.select(
            resumed.execution_id,
            [protocol.input_handle(input_id), protocol.execution_handle(child)],
            timeout_ms=0,
            suspend=False,
        )
        assert result["winner"] == 1
        assert result["value"]["value"] == "child done"
        resumed.conn.complete(resumed.execution_id, value="resumed")
        assert ctx.result(resp["runId"])["value"]["data"] == "resumed"
