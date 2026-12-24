"""A worker carrying a result across an engine restart.

The engine is stopped and started again as a process, on the same data,
while a real worker holds a finished execution: the worker has to keep
trying to reconnect, the engine has to restore the worker's session from
disk, and the result has to reach it. Neither half can show that alone.

And a worker losing its connection with requests outstanding.
"""

import time

from support import cli, protocol
from support.helpers import managed_worker, poll_result
from support.manifest import task, workflow
from support.proxy import TCPProxy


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


def test_children_are_made_once_when_the_connection_is_lost(
    engine, project_id, tmp_path
):
    """Every child asked for is made, once, however many replies are lost.

    The worker reaches the engine through a proxy whose connections are cut
    while children are being submitted. The worker can't tell which of those
    it has had no answer for were made, so it asks for them all again.
    """
    host = f"{project_id}.localhost:{engine.port}"
    proxy = TCPProxy("127.0.0.1", engine.port)
    rounds, batch = 5, 100
    try:
        with managed_worker(
            [workflow("test", "parent"), task("test", "child")],
            f"{project_id}.localhost:{proxy.port}",
            tmp_path,
        ) as executor:
            run_id = cli.submit("test/parent", host=host)["runId"]
            ex = executor.next_execute()

            made = []
            for number in range(rounds):
                ids = {1000 + number * batch + n for n in range(batch)}
                for request_id in sorted(ids):
                    ex.conn.send(
                        protocol.submit_execution_request(
                            request_id, ex.execution_id, "test", "child", []
                        )
                    )
                # At a different point in each round.
                time.sleep(number * 0.004)
                proxy.disconnect()
                while ids:
                    response = ex.conn.recv(timeout=20)
                    ids.remove(response["id"])
                    assert "error" not in response, response
                    made.append(response["result"]["execution_id"])

            count = rounds * batch
            assert sorted(made) == sorted(f"{run_id}:{n + 2}:1" for n in range(count))
            assert len(cli.runs_inspect(run_id, host=host)["steps"]) == count + 1
            ex.conn.complete(ex.execution_id)
    finally:
        proxy.close()
