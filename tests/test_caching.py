"""Tests that the CLI carries caching and memo between an adapter and the
engine: a cache config on a child submit, and a workflow's memo setting from
its manifest through ``coflux submit``.

What counts as a hit (keys, versions, workspaces, failures) is tested in the
engine's own suite, and the CLI's rewriting of the cache config in the CLI's.
"""

from support.manifest import task, workflow
from support.protocol import json_args


def test_cache_hit(worker):
    """A cached child task submitted again with the same arguments resolves to
    the first result without running again.
    """
    targets = [
        workflow("test", "main"),
        task("test", "expensive", parameters=["x"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        # First submit - cache miss, task executes
        ref1 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "expensive",
            json_args(42),
            cache={"params": True},
        )

        ex1 = ctx.executor.next_execute()
        ex1.conn.complete(ex1.execution_id, value=84)

        assert ex0.conn.resolve(ex0.execution_id, ref1)["value"] == 84

        # Second submit - same target + args, should be cached
        ref2 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "expensive",
            json_args(42),
            cache={"params": True},
        )

        # Should resolve immediately from cache (no second execute)
        assert ex0.conn.resolve(ex0.execution_id, ref2)["value"] == 84

        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"


def test_run_level_memo_inherited_by_child_tasks(worker):
    """A workflow declared with ``memo=True`` has its child tasks memoised,
    without their asking.
    """
    targets = [
        workflow("test", "main", memo=True),
        task("test", "compute", parameters=["x"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        # First submit - task has no memo of its own, inherits from run
        ref1 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "compute",
            json_args(10),
        )

        ex1 = ctx.executor.next_execute()
        ex1.conn.complete(ex1.execution_id, value=99)

        assert ex0.conn.resolve(ex0.execution_id, ref1)["value"] == 99

        # Second submit with same args - should reuse (memo inherited from run)
        ref2 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "compute",
            json_args(10),
        )

        # Should resolve from memo hit (no second execute)
        assert ex0.conn.resolve(ex0.execution_id, ref2)["value"] == 99

        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"
