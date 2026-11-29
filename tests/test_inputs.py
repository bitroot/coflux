"""Tests that the CLI carries inputs between an adapter, the ``coflux inputs``
commands and the engine: an input submitted by an execution, answered from
the command line, and read back by the execution, directly or after
suspending for it.

What the engine decides about inputs (keys, schemas, dismissal,
cancellation, archived runs) is tested in the engine's own suite, and the
``inputs`` commands in the CLI's.
"""

import time

from support import cli, protocol
from support.manifest import workflow


def wait_for_input_gate(ctx, input_id, timeout=10):
    """Poll the queue topic until an execution is waiting on the input, and
    return its ID.
    """
    deadline = time.monotonic() + timeout
    while True:
        queue = ctx.queue()
        for execution_id, entry in queue.items():
            if {"type": "input", "inputId": input_id} in entry["dependencies"]:
                return execution_id
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"no execution waiting on input {input_id} within {timeout}s; "
                f"queue={queue}"
            )
        time.sleep(0.05)


def test_submit_and_respond_input(worker):
    """An input submitted by an execution and answered with ``coflux inputs
    respond`` resolves to that answer.
    """
    targets = [workflow("test", "ask")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "ask")
        ex = ctx.executor.next_execute()

        input_id = ex.conn.submit_input(ex.execution_id, "What is your name?")
        assert isinstance(input_id, str)
        assert "/i" in input_id  # Run-scoped format: R<run_id>/i<number>

        cli.inputs_respond(input_id, "Alice", host=ctx.host)

        result = ex.conn.resolve_input(input_id, ex.execution_id)
        assert result is not None
        assert result["value"] == "Alice"

        ex.conn.complete(ex.execution_id, value="done")
        run_result = ctx.result(resp["runId"])
        assert run_result["type"] == "value"
        assert run_result["value"]["data"] == "done"


def test_input_no_schema(worker):
    """Input with just a template (no schema, no key) works."""
    targets = [workflow("test", "simple")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "simple")
        ex = ctx.executor.next_execute()

        input_id = ex.conn.submit_input(ex.execution_id, "Enter something")
        cli.inputs_respond(input_id, {"nested": "data"}, host=ctx.host)

        result = ex.conn.resolve_input(input_id, ex.execution_id)
        assert result["value"] == {"nested": "data"}

        ex.conn.complete(ex.execution_id, value="ok")
        assert ctx.result(resp["runId"])["type"] == "value"


def test_input_suspends_execution(worker):
    """An execution that suspends waiting on an input is resumed by a new
    attempt once the input is answered, and that attempt reads the answer.
    """
    targets = [workflow("test", "suspend")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "suspend")
        ex = ctx.executor.next_execute()

        input_id = ex.conn.submit_input(ex.execution_id, "Waiting...")

        # The engine suspends the execution and aborts it, so the connection
        # closes before any response arrives; the request isn't waited on.
        msg = protocol.select_request(
            None,
            ex.execution_id,
            [protocol.input_handle(input_id)],
            timeout_ms=0,
            suspend=True,
        )
        msg["id"] = 999
        ex.conn.send(msg)

        successor = wait_for_input_gate(ctx, input_id)
        assert successor != ex.execution_id

        cli.inputs_respond(input_id, "hello", host=ctx.host)

        ex2 = ctx.executor.next_execute()
        assert ex2.execution_id == successor

        result2 = ex2.conn.resolve_input(input_id, ex2.execution_id)
        assert result2["value"] == "hello"

        ex2.conn.complete(ex2.execution_id, value="resumed")
        run_result = ctx.result(resp["runId"])
        assert run_result["type"] == "value"
        assert run_result["value"]["data"] == "resumed"
