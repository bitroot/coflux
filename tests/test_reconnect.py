"""A worker carrying a result across an engine restart.

The engine is stopped and started again as a process, on the same data,
while a real worker holds a finished execution: the worker has to keep
trying to reconnect, the engine has to restore the worker's session from
disk, and the result has to reach it. Neither half can show that alone.
"""

from support import cli
from support.helpers import managed_worker, poll_result
from support.manifest import workflow


def test_result_buffered_across_engine_restart(isolated_engine, tmp_path):
    """A result finished while the engine is down is delivered once it's back."""
    engine, host = isolated_engine
    targets = [workflow("test", "my_workflow")]

    with managed_worker(targets, host, tmp_path) as executor:
        resp = cli.submit("test/my_workflow", host=host)
        run_id = resp["runId"]

        ex = executor.next_execute()
        assert ex.target == "my_workflow"

        engine.stop()

        # Whether or not the worker has noticed the engine go, it holds the
        # result until a connection to the engine takes it.
        ex.conn.complete(ex.execution_id, value=42)

        # Same port, same data directory.
        engine.start()

        result = poll_result(run_id, host, timeout=20)
        assert result["type"] == "value"
        assert result["value"]["data"] == 42
