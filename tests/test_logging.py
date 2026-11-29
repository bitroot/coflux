"""End-to-end checks of logging through the CLI.

What a run's logs hold, and how they are stored, filtered and paged, is
tested in the engine's own suite; how the CLI batches log messages and
converts their values is tested in the CLI's. These tests show the two
working together: a log sent by the adapter is posted by a real worker,
accepted by the engine, and read back with `coflux logs`.
"""

import json
import queue
import threading

from support import cli
from support.manifest import workflow
from support.protocol import inline_value, log_message


def test_log_retrieval_via_cli(worker):
    """Logs sent by the adapter, one of them with a value, are read back with `coflux logs`."""
    targets = [workflow("test", "log_retrieve")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "log_retrieve")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        ex.conn.send(log_message(ex.execution_id, "info", "hello from cli"))
        ex.conn.send(log_message(ex.execution_id, "warning", "a warning"))
        ex.conn.send(
            log_message(
                ex.execution_id,
                "error",
                "processing {data}",
                values={"data": inline_value({"id": 42})},
            )
        )
        # Returns once the worker has posted what it holds.
        assert "result" in ex.conn.flush(ex.execution_id)

        logs = ctx.logs(run_id)["logs"]
        assert [l["template"] for l in logs] == [
            "hello from cli",
            "a warning",
            "processing {data}",
        ]
        # The value as the CLI converted it, and the engine accepted it.
        assert logs[2]["values"]["data"]["type"] == "raw"
        assert logs[2]["values"]["data"]["data"] == {"id": 42}

        ex.conn.complete(ex.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"


def _lines(proc):
    """A queue of the process's output lines, read on a thread so that a
    test can wait for one with a deadline."""
    lines = queue.Queue()

    def read():
        for line in proc.stdout:
            lines.put(line)

    threading.Thread(target=read, daemon=True).start()
    return lines


def test_log_follow_via_cli(worker):
    """Following a run's logs gives what's there already, then what arrives."""
    targets = [workflow("test", "log_follow")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "log_follow")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Stored before anything follows the run
        ex.conn.send(log_message(ex.execution_id, "info", "before"))
        assert "result" in ex.conn.flush(ex.execution_id)

        proc = cli.logs_follow(run_id, host=ctx.host, workspace=ctx.workspace)
        try:
            lines = _lines(proc)
            assert json.loads(lines.get(timeout=10))["template"] == "before"

            # And sent while it's being followed
            ex.conn.send(log_message(ex.execution_id, "warning", "after"))
            assert json.loads(lines.get(timeout=10))["template"] == "after"
        finally:
            proc.kill()
            proc.wait()

        ex.conn.complete(ex.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"
