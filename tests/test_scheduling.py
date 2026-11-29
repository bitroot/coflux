"""Tests that the CLI carries scheduling between an adapter and the engine:
``defer`` and ``delay_ms`` on a child submit, ``execute_after`` on a
suspension, and ``requires`` matched against a worker's ``provides``.

When the engine dispatches, defers, cancels or resumes an execution is
tested in the engine's own suite, on a fake clock, and the CLI's
translation of these settings in the CLI's.
"""

import time

from support.manifest import task, workflow
from support.protocol import json_args


def test_defer_deduplicates(worker):
    """Two delayed child tasks with the same defer key run once, and both
    resolve to that one result.
    """
    targets = [
        workflow("test", "main"),
        task("test", "compute", parameters=["x"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        # The delay keeps either from being assigned before both are
        # submitted, so the engine sees both waiting and defers one to the
        # other.
        ref1 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "compute",
            json_args(42),
            defer_config={"params": True},
            delay=300,
        )
        ref2 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "compute",
            json_args(42),
            defer_config={"params": True},
            delay=300,
        )

        ex1 = ctx.executor.next_execute(timeout=5)
        ex1.conn.complete(ex1.execution_id, value=99)

        assert ex0.conn.resolve(ex0.execution_id, ref1)["value"] == 99
        assert ex0.conn.resolve(ex0.execution_id, ref2)["value"] == 99

        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"


def test_suspend_with_execute_after(worker):
    """An execution that suspends with ``execute_after`` is resumed by a new
    attempt, no earlier than that time.
    """
    targets = [workflow("test", "suspendable")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "suspendable")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        execute_after = int(time.time() * 1000) + 300
        ex0.conn.suspend(ex0.execution_id, execute_after=execute_after)

        ex1 = ctx.executor.next_execute(timeout=5)
        assert time.time() * 1000 >= execute_after
        assert ex1.execution_id != ex0.execution_id

        ex1.conn.complete(ex1.execution_id, value="resumed later")
        assert ctx.result(run_id)["value"]["data"] == "resumed later"


def test_requires_matching(worker):
    """A child task that requires a tag goes to the worker that provides it,
    not to an untagged worker with room.

    The workflow is only hosted by the untagged worker, which keeps a slot
    free for the child, so it's the tag that decides where the child goes.
    """
    targets = [
        workflow("test", "main"),
        task("test", "compute", requires={"gpu": ["cuda-12"]}),
    ]

    with (
        worker(targets, concurrency=2) as untagged,
        worker(
            [task("test", "compute", requires={"gpu": ["cuda-12"]})],
            provides={"gpu": ["cuda-12"]},
        ) as tagged,
    ):
        resp = untagged.submit("test", "main")

        ex = untagged.executor.next_execute(timeout=5)
        assert ex.target == "main"

        ref = ex.conn.submit_task(
            ex.execution_id,
            "test",
            "compute",
            [],
            requires={"gpu": ["cuda-12"]},
        )

        child = tagged.executor.next_execute(timeout=5)
        assert child.target == "compute"
        child.conn.complete(child.execution_id, value="computed")

        assert ex.conn.resolve(ex.execution_id, ref)["value"] == "computed"
        ex.conn.complete(ex.execution_id, value="done")
        assert untagged.result(resp["runId"])["value"]["data"] == "done"
