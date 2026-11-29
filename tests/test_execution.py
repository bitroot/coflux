"""Tests that the CLI carries execution between an adapter and the engine: a
run submitted with ``coflux submit``, its execution sent to the adapter, the
adapter's result, error and child submissions passed back, and the outcome
read with ``coflux runs``.

What the engine decides (dispatch, results, errors, child runs, idempotency)
is tested in the engine's own suite, and the CLI's translation of values,
errors and tracebacks in the CLI's.
"""

import json

from support.manifest import task, workflow
from support.protocol import json_args


def test_simple_workflow(worker):
    """A workflow submitted with ``coflux submit`` is executed, and its result
    is what ``coflux runs result`` shows.
    """
    targets = [workflow("test", "my_workflow")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "my_workflow")

        ex = ctx.executor.next_execute()
        assert ex.target == "my_workflow"
        assert ex.arguments == []
        ex.conn.complete(ex.execution_id, value=42)

        result = ctx.result(resp["runId"])
        assert result["type"] == "value"
        assert result["value"]["data"] == 42


def test_workflow_with_arguments(worker):
    """Arguments given to ``coflux submit`` reach the execution as the values
    they were given.
    """
    targets = [workflow("test", "greet", parameters=["name", "count"])]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "greet", '"hello"', "3")

        ex = ctx.executor.next_execute()
        assert [a["value"] for a in ex.arguments] == ["hello", 3]
        ex.conn.complete(ex.execution_id, value="hello hello hello")

        assert ctx.result(resp["runId"])["value"]["data"] == "hello hello hello"


def test_workflow_error(worker):
    """An error an execution reports is the run's result, with its type, its
    message and the frames of its traceback.
    """
    targets = [workflow("test", "failing")]

    traceback = '  File "test.py", line 10, in my_func\n    x = 1/0'

    with worker(targets) as ctx:
        resp = ctx.submit("test", "failing")

        ex = ctx.executor.next_execute()
        ex.conn.fail(
            ex.execution_id,
            "ZeroDivisionError",
            "division by zero",
            traceback=traceback,
        )

        result = ctx.result(resp["runId"])
        assert result["type"] == "error"
        assert result["error"]["type"] == "ZeroDivisionError"
        assert result["error"]["message"] == "division by zero"
        assert result["error"]["frames"][0] == {
            "file": "test.py",
            "line": 10,
            "name": "my_func",
            "code": "x = 1/0",
        }


def test_task_from_workflow(worker):
    """A child task submitted by an execution is run, and the execution
    resolves it to what it returned.
    """
    targets = [
        workflow("test", "orchestrator"),
        task("test", "compute", parameters=["x"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "orchestrator")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()
        assert ex0.target == "orchestrator"

        ref = ex0.conn.submit_task(ex0.execution_id, "test", "compute", json_args("10"))

        ex1 = ctx.executor.next_execute()
        assert ex1.target == "compute"
        ex1.conn.complete(ex1.execution_id, value=20)

        resolved = ex0.conn.resolve(ex0.execution_id, ref)
        assert resolved["type"] == "inline"
        assert resolved["value"] == 20

        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"


def test_task_error_propagation(worker):
    """An execution resolving a child task that failed is told the child's
    error type and message.
    """
    targets = [
        workflow("test", "main"),
        task("test", "failing_task"),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        ref = ex0.conn.submit_task(ex0.execution_id, "test", "failing_task", [])

        ex1 = ctx.executor.next_execute()
        ex1.conn.fail(ex1.execution_id, "RuntimeError", "task failed")

        result = ex0.conn.resolve(ex0.execution_id, ref)
        assert result["status"] == "error"
        assert result["error"]["type"] == "RuntimeError"
        assert result["error"]["message"] == "task failed"

        ex0.conn.complete(ex0.execution_id, value="handled")
        assert ctx.result(run_id)["value"]["data"] == "handled"


def test_rerun_step(worker):
    """A step re-run with ``coflux runs rerun`` is run again by a new attempt,
    whose result becomes the run's.
    """
    targets = [workflow("test", "my_workflow")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "my_workflow")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()
        ex0.conn.complete(ex0.execution_id, value="first")

        result = ctx.result(run_id)
        assert result["value"]["data"] == "first"

        data = ctx.inspect(run_id)
        step_ids = list(data["steps"].keys())
        assert len(step_ids) == 1
        step_id = step_ids[0]

        rerun_resp = ctx.rerun(step_id)
        assert rerun_resp["attempt"] > 1

        ex1 = ctx.executor.next_execute()
        assert ex1.execution_id != ex0.execution_id
        ex1.conn.complete(ex1.execution_id, value="rerun")

        result = ctx.result(run_id)
        assert result["value"]["data"] == "rerun"


def test_blob_argument_round_trip(worker, tmp_path):
    """A child argument over the blob threshold goes through the engine's blob
    store and reaches the child's execution as a file with the same content.
    """
    targets = [
        workflow("test", "main"),
        task("test", "process", parameters=["data"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        # Create a temp file larger than blob threshold (100 bytes)
        content = "x" * 200
        blob_file = tmp_path / "blob_arg.json"
        blob_file.write_text(json.dumps(content))

        # Submit task with file-type argument
        file_arg = [{"type": "file", "format": "json", "path": str(blob_file)}]
        ref = ex0.conn.submit_task(ex0.execution_id, "test", "process", file_arg)

        # Receiving executor should get the argument as a file
        ex1 = ctx.executor.next_execute()
        assert ex1.target == "process"
        assert len(ex1.arguments) == 1
        assert ex1.arguments[0]["type"] == "file"
        assert "path" in ex1.arguments[0]

        # Read the file to verify content survived the blob round-trip
        with open(ex1.arguments[0]["path"]) as f:
            received = json.load(f)
        assert received == content

        ex1.conn.complete(ex1.execution_id, value="processed")
        assert ex0.conn.resolve(ex0.execution_id, ref)["value"] == "processed"

        ex0.conn.complete(ex0.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"
