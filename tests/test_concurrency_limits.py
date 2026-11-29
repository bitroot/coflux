"""Tests that the CLI carries concurrency limits between an adapter and the
engine: a limit declared in a manifest or on a child submit reaches the
engine, which holds the execution back and says so on the queue.

What the engine decides about permits (keys, namespaces, release, restarts)
is tested in the engine's own suite, and the CLI's handling of the
manifest's concurrency settings in the CLI's. A gate is observed on the
queue topic rather than inferred from an execution not arriving.
"""

import time

from support.manifest import task, workflow
from support.protocol import json_args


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


def test_params_key_isolates_values(worker):
    """A limit keyed on an argument and a namespace holds back a repeat of
    that argument, from any target naming the namespace, and nothing else.

    The limit, the parameters it's keyed on and the namespace are all carried
    on the child submit.
    """
    targets = [
        workflow("test", "main"),
        task("test", "compute", parameters=["x"]),
        task("test", "other", parameters=["x"]),
    ]

    with worker(targets, concurrency=6) as ctx:
        resp = ctx.submit("test", "main")
        ex0 = ctx.executor.next_execute()

        config = {"limit": 1, "params": [0], "namespace": "pool"}
        ex0.conn.submit_task(
            ex0.execution_id, "test", "compute", json_args(1), concurrency_config=config
        )
        ex0.conn.submit_task(
            ex0.execution_id, "test", "compute", json_args(2), concurrency_config=config
        )

        # Different arguments, different keys: both run.
        first = ctx.executor.next_execute(timeout=5)
        second = ctx.executor.next_execute(timeout=5)
        by_value = {ex.arguments[0]["value"]: ex for ex in (first, second)}
        assert set(by_value) == {1, 2}

        # Another target in the same namespace, with an argument already
        # running, is held back by the one running it.
        ex0.conn.submit_task(
            ex0.execution_id, "test", "other", json_args(1), concurrency_config=config
        )
        _, gate = wait_for_gate(ctx, "concurrency")
        assert gate["holders"] == [by_value[1].execution_id]

        for ex in (first, second):
            ex.conn.complete(ex.execution_id, value="done")

        third = ctx.executor.next_execute(timeout=5)
        assert third.target == "other"
        assert third.arguments[0]["value"] == 1
        third.conn.complete(third.execution_id, value="done")

        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(resp["runId"])["value"]["data"] == "done"


def test_workflow_manifest_round_trip(worker):
    """A limit declared in a workflow's manifest is registered as declared,
    and holds back a second run submitted with ``coflux submit``.
    """
    targets = [
        workflow("test", "limited", parameters=["x"], concurrency={"limit": 1}),
    ]

    with worker(targets, concurrency=4) as ctx:
        manifests = ctx.inspect_manifests()
        assert manifests["test"]["limited"]["concurrency"] == {
            "limit": 1,
            "params": False,
            "namespace": None,
        }

        first_resp = ctx.submit("test", "limited", "1")
        second_resp = ctx.submit("test", "limited", "2")

        first = ctx.executor.next_execute(timeout=5)
        _, gate = wait_for_gate(ctx, "concurrency")
        assert gate["limit"] == 1
        assert gate["holders"] == [first.execution_id]

        first.conn.complete(first.execution_id, value="first")

        second = ctx.executor.next_execute(timeout=5)
        second.conn.complete(second.execution_id, value="second")

        assert {
            ctx.result(first_resp["runId"])["value"]["data"],
            ctx.result(second_resp["runId"])["value"]["data"],
        } == {"first", "second"}


def test_queue_topic_reports_gate(worker):
    """The queue, as ``coflux queue`` shows it, names the concurrency gate
    holding an execution back and the execution holding it.
    """
    targets = [
        workflow("test", "main"),
        task("test", "compute", parameters=["x"]),
    ]

    with worker(targets, concurrency=4) as ctx:
        resp = ctx.submit("test", "main")
        ex0 = ctx.executor.next_execute()

        config = {"limit": 1}
        ex0.conn.submit_task(
            ex0.execution_id, "test", "compute", json_args(1), concurrency_config=config
        )
        ex0.conn.submit_task(
            ex0.execution_id, "test", "compute", json_args(2), concurrency_config=config
        )

        holder = ctx.executor.next_execute(timeout=5)
        gated_id, gate = wait_for_gate(ctx, "concurrency")
        assert gated_id != holder.execution_id
        assert gate["limit"] == 1
        assert gate["holders"] == [holder.execution_id]
        assert gate["key"]

        holder.conn.complete(holder.execution_id, value="first")

        waiter = ctx.executor.next_execute(timeout=5)
        assert waiter.execution_id == gated_id
        assert not [
            d
            for d in ctx.queue()[waiter.execution_id]["dependencies"]
            if d["type"] == "concurrency"
        ]

        waiter.conn.complete(waiter.execution_id, value="second")
        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(resp["runId"])["value"]["data"] == "done"
