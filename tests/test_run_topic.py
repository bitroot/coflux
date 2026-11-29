"""End-to-end checks of the run topics through the CLI.

The run topic is a skeleton: the tree from the initial step with the latest
attempt of each step expanded, and each group collapsed to its first member
plus a summary of the rest; the group topic lists a group's members. How the
engine builds and updates these is tested in its own suite. These tests show
what an execution sends through a real worker (groups, metric definitions)
reaching the topics, read back with `coflux runs inspect`.
"""

import time

from support.manifest import task, workflow
from support.protocol import (
    define_metric_notification,
    json_args,
    register_group_notification,
)


def wait_for(fn, timeout=5, interval=0.1):
    deadline = time.time() + timeout
    while True:
        value = fn()
        if value:
            return value
        if time.time() > deadline:
            raise TimeoutError("condition not met")
        time.sleep(interval)


def test_execution_groups(worker):
    """Tasks submitted in a registered group are collapsed in the run topic and listed in the group's."""
    targets = [
        workflow("test", "grouped"),
        task("test", "item", parameters=["x"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "grouped")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        ex0.conn.send(
            register_group_notification(ex0.execution_id, group_id=1, name="batch")
        )
        ref1 = ex0.conn.submit_task(
            ex0.execution_id, "test", "item", json_args("a"), group_id=1
        )
        ref2 = ex0.conn.submit_task(
            ex0.execution_id, "test", "item", json_args("b"), group_id=1
        )

        # Each task gets a fresh connection
        ex_t1 = ctx.executor.next_execute()
        ex_t1.conn.complete(ex_t1.execution_id, value="ok")
        ex_t2 = ctx.executor.next_execute()
        ex_t2.conn.complete(ex_t2.execution_id, value="ok")

        ex0.conn.resolve(ex0.execution_id, ref1)
        ex0.conn.resolve(ex0.execution_id, ref2)
        ex0.conn.complete(ex0.execution_id, value="grouped")
        assert ctx.result(run_id)["value"]["data"] == "grouped"

        # The run topic collapses the group to its first member plus a
        # summary; the group topic lists every member, in order.
        data = ctx.inspect(run_id)
        child_steps = [s for s in data["steps"].values() if s.get("target") == "item"]
        assert len(child_steps) == 1
        root_step = data["steps"][f"{run_id}:1"]
        group = root_step["executions"]["1"]["groups"]["1"]
        assert group["name"] == "batch"
        assert group["members"]["total"] == 2

        members = ctx.inspect_group(run_id, ex0.execution_id, 1)
        assert members["name"] == "batch"
        assert members["order"] == [f"{run_id}:2", f"{run_id}:3"]


def test_metric_definitions(worker):
    """Metrics defined by an execution are shown in the run topic, each as it was first defined."""
    targets = [workflow("test", "main")]

    with worker(targets) as ctx:
        run_id = ctx.submit("test", "main")["runId"]
        ex = ctx.executor.next_execute()
        ex.conn.send(
            define_metric_notification(
                ex.execution_id,
                "loss",
                {"group": "training", "scale": "ratio", "lower": 0, "upper": 1},
            )
        )
        ex.conn.send(
            define_metric_notification(
                ex.execution_id, "done", {"units": "items", "progress": True}
            )
        )
        # A key is defined once: a different definition later doesn't replace it
        ex.conn.send(define_metric_notification(ex.execution_id, "loss"))

        def metrics():
            steps = ctx.inspect(run_id)["steps"]
            return steps[f"{run_id}:1"]["executions"]["1"]["metrics"]

        def both_defined():
            defined = metrics()
            return defined if len(defined) == 2 else None

        defined = wait_for(both_defined)
        assert defined == {
            "loss": {
                "group": "training",
                "groupUnits": None,
                "groupLower": None,
                "groupUpper": None,
                "scale": "ratio",
                "units": None,
                "progress": False,
                "lower": 0,
                "upper": 1,
            },
            "done": {
                "group": None,
                "groupUnits": None,
                "groupLower": None,
                "groupUpper": None,
                "scale": None,
                "units": "items",
                "progress": True,
                "lower": None,
                "upper": None,
            },
        }

        ex.conn.complete(ex.execution_id, value="ok")
        assert ctx.result(run_id)["value"]["data"] == "ok"
        assert metrics() == defined
