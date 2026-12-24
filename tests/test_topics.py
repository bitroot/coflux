"""End-to-end checks of the workspace topics.

What each workspace topic holds, and how it is kept up to date, is tested in
the engine's own suite. This test shows what a real worker declares and
registers when it starts reaching those topics, read over REST.
"""

import time

from support.helpers import get_topic, workspace_id
from support.manifest import task, workflow


def wait_for(fn, timeout=5, interval=0.1):
    deadline = time.time() + timeout
    while True:
        value = fn()
        if value is not None:
            return value
        if time.time() > deadline:
            raise TimeoutError("condition not met")
        time.sleep(interval)


def test_worker_in_workspace_topics(worker):
    """A worker's session, with its concurrency, targets and load, and the workflows it registers are shown in the workspace's topics."""
    targets = [
        workflow("test", "main", parameters=["x"], retries={"limit": 1}, delay=3),
        task("test", "child"),
    ]

    with worker(targets, concurrency=2) as ctx:
        ws = workspace_id(ctx.host, ctx.workspace)

        def sessions():
            return get_topic(ctx.host, "workspaces", ws, "sessions")

        def manifests():
            return get_topic(ctx.host, "workspaces", ws, "manifests")

        # Only workflows are registered; tasks are only declared.
        assert manifests() == {
            "test": {
                "main": {
                    "parameters": [{"name": "x", "default": None, "annotation": None}],
                    "waitFor": [],
                    "cache": None,
                    "defer": None,
                    "delayMs": 3,
                    "retries": {"limit": 1, "backoffMinMs": 0, "backoffMaxMs": 0},
                    "requires": {},
                    "concurrency": None,
                }
            }
        }

        [(session_id, session)] = sessions().items()
        assert session == {
            "connected": True,
            "activated": True,
            "executing": 0,
            "concurrency": 2,
            "poolName": None,
            "targets": {"test": ["child", "main"]},
            "provides": {},
            "accepts": {},
            "workerState": None,
            "executions": 0,
            # Nobody in particular, with authentication off.
            "createdBy": None,
        }

        run_id = ctx.submit("test", "main", '"a"')["runId"]
        ex = ctx.executor.next_execute()
        wait_for(lambda: True if sessions()[session_id]["executing"] == 1 else None)
        assert sessions()[session_id]["executions"] == 1

        ex.conn.complete(ex.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"
        wait_for(lambda: True if sessions()[session_id]["executing"] == 0 else None)
