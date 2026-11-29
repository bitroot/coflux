"""Tests that the CLI carries group concurrency limits between an adapter and
the engine: ``cf.group(concurrency=n)`` is registered with the group
(``register_group``) and then carried by each child submitted with that
``group_id``.

What the engine decides about groups (which children count, release,
retries, restarts) is tested in the engine's own suite, and the CLI's
passing on of ``register_group`` in the CLI's. A gate is observed on the
queue topic rather than inferred from an execution not arriving.
"""

import time

from support.manifest import task, workflow
from support.protocol import json_args, register_group_notification


def wait_for_gate(ctx, gate_type, timeout=10):
    """Poll the queue topic until exactly one execution is gated, and
    return ``(execution_id, gate)``.
    """
    deadline = time.monotonic() + timeout
    while True:
        queue = ctx.queue()
        gated = {
            execution_id: gates[0]
            for execution_id, entry in queue.items()
            if (gates := [d for d in entry["dependencies"] if d["type"] == gate_type])
        }
        if len(gated) == 1:
            return next(iter(gated.items()))
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"expected exactly one {gate_type}-gated execution within "
                f"{timeout}s; queue={queue}"
            )
        time.sleep(0.05)


def register_group(ex, group_id=0, concurrency=None, name=None):
    ex.conn.send(
        register_group_notification(
            ex.execution_id, group_id=group_id, name=name, concurrency=concurrency
        )
    )


def test_queue_topic_reports_group_gate(worker):
    """A group's limit holds back its second child, and the queue names the
    group, its parent and the child holding it.
    """
    targets = [
        workflow("test", "main"),
        task("test", "item", parameters=["x"]),
    ]

    with worker(targets, concurrency=6) as ctx:
        resp = ctx.submit("test", "main")
        ex0 = ctx.executor.next_execute()

        register_group(ex0, concurrency=1)
        ex0.conn.submit_task(ex0.execution_id, "test", "item", json_args(1), group_id=0)
        ex0.conn.submit_task(ex0.execution_id, "test", "item", json_args(2), group_id=0)

        holder = ctx.executor.next_execute(timeout=5)
        gated_id, gate = wait_for_gate(ctx, "group")
        assert gated_id != holder.execution_id
        assert gate["limit"] == 1
        assert gate["parent"] == ex0.execution_id
        assert gate["group"] == 0
        assert gate["key"] == f"{ex0.execution_id}/0"
        assert gate["holders"] == [holder.execution_id]

        holder.conn.complete(holder.execution_id, value="first")

        waiter = ctx.executor.next_execute(timeout=5)
        assert waiter.execution_id == gated_id
        assert not [
            d
            for d in ctx.queue()[waiter.execution_id]["dependencies"]
            if d["type"] == "group"
        ]

        waiter.conn.complete(waiter.execution_id, value="second")
        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(resp["runId"])["value"]["data"] == "done"
