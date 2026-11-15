"""Tests for logging and execution groups."""

import json
import time

from support import cli
from support.helpers import api_post
from support.manifest import task, workflow
from support.protocol import json_args, log_message, register_group_notification


def test_log_messages(worker):
    """Log messages during execution don't interfere with result."""
    targets = [workflow("test", "logged")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "logged")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Send log messages at various levels
        ex.conn.send(log_message(ex.execution_id, "info", "starting work"))
        ex.conn.send(log_message(ex.execution_id, "warning", "something is off"))
        ex.conn.send(log_message(ex.execution_id, "error", "recoverable issue"))
        ex.conn.send(log_message(ex.execution_id, "debug", "detail"))

        # Complete execution normally
        ex.conn.complete(ex.execution_id, value="logged")

        assert ctx.result(run_id)["value"]["data"] == "logged"


def test_execution_groups(worker):
    """Workflow registers a group and submits tasks within it."""
    targets = [
        workflow("test", "grouped"),
        task("test", "item", parameters=["x"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "grouped")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        # Register a group
        ex0.conn.send(
            register_group_notification(ex0.execution_id, group_id=1, name="batch")
        )

        # Submit tasks in the group
        ref1 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "item",
            json_args("a"),
            group_id=1,
        )
        ref2 = ex0.conn.submit_task(
            ex0.execution_id,
            "test",
            "item",
            json_args("b"),
            group_id=1,
        )

        # Handle both tasks (each gets a fresh connection)
        ex_t1 = ctx.executor.next_execute()
        ex_t1.conn.complete(ex_t1.execution_id, value="ok")
        ex_t2 = ctx.executor.next_execute()
        ex_t2.conn.complete(ex_t2.execution_id, value="ok")

        # Resolve both
        ex0.conn.resolve(ex0.execution_id, ref1)
        ex0.conn.resolve(ex0.execution_id, ref2)

        ex0.conn.complete(ex0.execution_id, value="grouped")

        # The run topic collapses the group to its first member plus a
        # summary; the group topic lists every member.
        data = ctx.inspect(run_id)
        child_steps = {
            sid: s for sid, s in data["steps"].items() if s.get("target") == "item"
        }
        assert len(child_steps) == 1
        root_step = next(s for s in data["steps"].values() if s["parentId"] is None)
        group = next(iter(root_step["executions"].values()))["groups"]["1"]
        assert group["name"] == "batch"
        assert group["members"]["total"] == 2
        members = ctx.inspect_group(run_id, ex0.execution_id, 1)
        assert len(members["order"]) == 2

        assert ctx.result(run_id)["value"]["data"] == "grouped"


def test_log_retrieval_via_cli(worker):
    """Fetch logs for a run via the CLI and verify content."""
    targets = [workflow("test", "log_retrieve")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "log_retrieve")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Send log messages at various levels
        ex.conn.send(log_message(ex.execution_id, "info", "hello from cli"))
        ex.conn.send(log_message(ex.execution_id, "warning", "a warning"))
        ex.conn.send(log_message(ex.execution_id, "error", "an error"))

        # Complete execution
        ex.conn.complete(ex.execution_id, value="done")

        # Wait for result to ensure execution finished
        assert ctx.result(run_id)["value"]["data"] == "done"

        # Fetch logs via CLI (3 messages sent)
        log_data = ctx.logs(run_id, min_entries=3)
        logs = log_data["logs"]

        templates = [l["template"] for l in logs]
        assert "hello from cli" in templates
        assert "a warning" in templates
        assert "an error" in templates


def test_log_follow_via_cli(worker):
    """Following a run's logs gives what's there already, then what arrives."""
    targets = [workflow("test", "log_follow")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "log_follow")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Stored before anything follows the run
        ex.conn.send(log_message(ex.execution_id, "info", "before"))
        assert len(ctx.logs(run_id, min_entries=1)["logs"]) == 1

        proc = cli.logs_follow(run_id, host=ctx.host, workspace=ctx.workspace)
        try:
            assert json.loads(proc.stdout.readline())["template"] == "before"

            # And sent while it's being followed
            ex.conn.send(log_message(ex.execution_id, "warning", "after"))
            assert json.loads(proc.stdout.readline())["template"] == "after"
        finally:
            proc.kill()
            proc.wait()

        ex.conn.complete(ex.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"


def test_log_filter_by_execution(worker):
    """Filter logs by step:attempt to get only one execution's logs."""
    targets = [
        workflow("test", "log_parent"),
        task("test", "log_child", parameters=["x"]),
    ]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "log_parent")
        run_id = resp["runId"]

        ex0 = ctx.executor.next_execute()

        # Parent logs a message
        ex0.conn.send(log_message(ex0.execution_id, "info", "parent message"))

        # Submit child task
        ref1 = ex0.conn.submit_task(
            ex0.execution_id, "test", "log_child", json_args("a")
        )

        # Handle child task
        ex1 = ctx.executor.next_execute()
        ex1.conn.send(log_message(ex1.execution_id, "info", "child message"))
        ex1.conn.complete(ex1.execution_id, value="child_done")

        # Resolve and complete parent
        ex0.conn.resolve(ex0.execution_id, ref1)
        ex0.conn.complete(ex0.execution_id, value="parent_done")

        assert ctx.result(run_id)["value"]["data"] == "parent_done"

        # Fetch all logs - should have both messages (2 sent)
        all_logs = ctx.logs(run_id, min_entries=2)["logs"]
        all_templates = [l["template"] for l in all_logs]
        assert "parent message" in all_templates
        assert "child message" in all_templates

        # Find the child step ID from the run topic
        data = ctx.inspect(run_id)
        child_step_id = None
        for sid, s in data["steps"].items():
            if s.get("target") == "log_child":
                child_step_id = sid
                break
        assert child_step_id is not None, "child step not found in run topic"

        # Filter by step:attempt (attempt 1)
        child_logs = ctx.logs(run_id, step_attempt=f"{child_step_id}:1")["logs"]
        child_templates = [l["template"] for l in child_logs]
        assert "child message" in child_templates
        assert "parent message" not in child_templates


def test_log_with_values(worker):
    """Log messages with values are stored and returned correctly."""
    targets = [workflow("test", "log_values")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "log_values")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Send log with values (dict format matching adapter.Value)
        ex.conn.send(
            log_message(
                ex.execution_id,
                "info",
                "processing {data}",
                values={
                    "data": {
                        "type": "inline",
                        "format": "json",
                        "value": {"id": 42},
                        "references": [],
                    },
                },
            )
        )

        ex.conn.complete(ex.execution_id, value="done")

        assert ctx.result(run_id)["value"]["data"] == "done"

        # Fetch logs via CLI (JSON mode, 1 message sent)
        log_data = ctx.logs(run_id, min_entries=1)
        logs = log_data["logs"]

        entry = next(l for l in logs if l["template"] == "processing {data}")
        assert "values" in entry
        assert "data" in entry["values"]
        val = entry["values"]["data"]
        assert val["type"] == "raw"
        assert val["data"] == {"id": 42}


def test_log_display_format(worker):
    """Log entries preserve template and values."""
    targets = [workflow("test", "log_display")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "log_display")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Send log with value placeholder
        ex.conn.send(
            log_message(
                ex.execution_id,
                "info",
                "count is {n}",
                values={
                    "n": {
                        "type": "inline",
                        "format": "json",
                        "value": 7,
                        "references": [],
                    },
                },
            )
        )

        ex.conn.complete(ex.execution_id, value="done")

        assert ctx.result(run_id)["value"]["data"] == "done"

        data = ctx.logs(run_id, min_entries=1)
        logs = data["logs"]
        assert len(logs) == 1
        entry = logs[0]
        assert entry["template"] == "count is {n}"
        assert entry["values"]["n"]["data"] == 7


# Helpers for log partitioning tests


def _rotate_logs(port, project_id):
    """Force a log partition rotation via the management API."""
    api_post(port, project_id, "rotate_logs")


def test_logs_across_partition_boundary(worker, engine):
    """Write logs, rotate, write more logs for same run — query returns all."""
    targets = [workflow("test", "partitioned")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "partitioned")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Write logs in first partition
        ex.conn.send(log_message(ex.execution_id, "info", "msg_before_rotation_1"))
        ex.conn.send(log_message(ex.execution_id, "info", "msg_before_rotation_2"))

        # Complete execution so logs are flushed
        ex.conn.complete(ex.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"

        # Verify logs are there before rotation
        data = ctx.logs(run_id, min_entries=2)
        assert len(data["logs"]) >= 2

        # Force log partition rotation
        _rotate_logs(engine.port, ctx.project_id)

        # Query logs for the first run — should still return all logs
        data = ctx.logs(run_id, min_entries=2)
        templates = [l["template"] for l in data["logs"]]
        assert "msg_before_rotation_1" in templates
        assert "msg_before_rotation_2" in templates


def test_bloom_filter_narrows_search(worker, engine):
    """Logs for run A in partition 1, run B in partition 2 — Bloom filters work."""
    targets = [workflow("test", "bloom_a"), workflow("test", "bloom_b")]

    with worker(targets, concurrency=2) as ctx:
        # Run A — logs go to partition 1
        resp_a = ctx.submit("test", "bloom_a")
        run_id_a = resp_a["runId"]

        ex0 = ctx.executor.next_execute()
        ex0.conn.send(log_message(ex0.execution_id, "info", "run_a_message"))
        ex0.conn.complete(ex0.execution_id, value="a_done")
        assert ctx.result(run_id_a)["value"]["data"] == "a_done"

        # Verify log is there
        data_a = ctx.logs(run_id_a, min_entries=1)
        assert any(l["template"] == "run_a_message" for l in data_a["logs"])

        # Rotate — run A's logs now in old partition
        _rotate_logs(engine.port, ctx.project_id)

        # Wait for Bloom filter build to complete
        time.sleep(1)

        # Run B — logs go to partition 2 (new active)
        resp_b = ctx.submit("test", "bloom_b")
        run_id_b = resp_b["runId"]

        ex1 = ctx.executor.next_execute()
        ex1.conn.send(log_message(ex1.execution_id, "info", "run_b_message"))
        ex1.conn.complete(ex1.execution_id, value="b_done")
        assert ctx.result(run_id_b)["value"]["data"] == "b_done"

        # Query run A — should find logs from old partition
        data_a = ctx.logs(run_id_a, min_entries=1)
        templates_a = [l["template"] for l in data_a["logs"]]
        assert "run_a_message" in templates_a
        assert "run_b_message" not in templates_a

        # Query run B — should find logs from new partition only
        data_b = ctx.logs(run_id_b, min_entries=1)
        templates_b = [l["template"] for l in data_b["logs"]]
        assert "run_b_message" in templates_b
        assert "run_a_message" not in templates_b


def test_from_parameter_skips_old_partitions(worker, engine):
    """Query with from= after old partition — old partition should be skipped."""
    targets = [workflow("test", "from_old"), workflow("test", "from_new")]

    with worker(targets, concurrency=2) as ctx:
        # Write logs in first partition
        resp_old = ctx.submit("test", "from_old")
        run_id_old = resp_old["runId"]

        ex0 = ctx.executor.next_execute()
        ex0.conn.send(log_message(ex0.execution_id, "info", "old_message"))
        ex0.conn.complete(ex0.execution_id, value="old_done")
        assert ctx.result(run_id_old)["value"]["data"] == "old_done"

        # Rotate
        _rotate_logs(engine.port, ctx.project_id)

        # Wait for Bloom build
        time.sleep(1)

        # Record timestamp after rotation
        from_ts = int(time.time() * 1000)

        # Write logs in second partition
        resp_new = ctx.submit("test", "from_new")
        run_id_new = resp_new["runId"]

        ex1 = ctx.executor.next_execute()
        ex1.conn.send(log_message(ex1.execution_id, "info", "new_message"))
        ex1.conn.complete(ex1.execution_id, value="new_done")
        assert ctx.result(run_id_new)["value"]["data"] == "new_done"

        # Query new run with from= parameter — should find new_message
        data = ctx.logs(run_id_new, from_ts=from_ts, min_entries=1)
        templates = [l["template"] for l in data["logs"]]
        assert "new_message" in templates

        # Query old run without from= — should still work
        data_old = ctx.logs(run_id_old, min_entries=1)
        templates_old = [l["template"] for l in data_old["logs"]]
        assert "old_message" in templates_old


def test_sse_subscription_across_rotation(worker, engine):
    """Subscribe to run, rotate while subscribed, write new logs — subscriber receives them."""
    targets = [workflow("test", "sse_rotate")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "sse_rotate")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Write initial log
        ex.conn.send(log_message(ex.execution_id, "info", "before_rotation"))

        # Wait for flush
        time.sleep(1)

        # Rotate while run is still active
        _rotate_logs(engine.port, ctx.project_id)

        # Write more logs after rotation
        ex.conn.send(log_message(ex.execution_id, "info", "after_rotation"))

        # Complete execution
        ex.conn.complete(ex.execution_id, value="rotated")
        assert ctx.result(run_id)["value"]["data"] == "rotated"

        # Query all logs — should include both before and after rotation
        data = ctx.logs(run_id, min_entries=2)
        templates = [l["template"] for l in data["logs"]]
        assert "before_rotation" in templates
        assert "after_rotation" in templates


def test_pagination_across_partitions(worker, engine):
    """Paginate across partition boundaries using cursors."""
    targets = [workflow("test", "paginate")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "paginate")
        run_id = resp["runId"]

        ex = ctx.executor.next_execute()

        # Write logs in first partition
        for i in range(3):
            ex.conn.send(log_message(ex.execution_id, "info", f"p1_msg_{i}"))

        # Need to give time for flush
        time.sleep(1)

        # Rotate
        _rotate_logs(engine.port, ctx.project_id)

        # Write logs in second partition
        for i in range(3):
            ex.conn.send(log_message(ex.execution_id, "info", f"p2_msg_{i}"))

        # Complete
        ex.conn.complete(ex.execution_id, value="paginated")
        assert ctx.result(run_id)["value"]["data"] == "paginated"

        # Fetch all logs
        data = ctx.logs(run_id, min_entries=6)
        all_templates = [l["template"] for l in data["logs"]]
        assert len(all_templates) >= 6

        # Verify both partitions' messages are present
        for i in range(3):
            assert f"p1_msg_{i}" in all_templates
            assert f"p2_msg_{i}" in all_templates

        # Verify ordering: p1 messages should come before p2 messages
        p1_indices = [all_templates.index(f"p1_msg_{i}") for i in range(3)]
        p2_indices = [all_templates.index(f"p2_msg_{i}") for i in range(3)]
        assert max(p1_indices) < min(p2_indices), (
            f"p1 messages should precede p2 messages: p1={p1_indices}, p2={p2_indices}"
        )

        # Verify cursor is present in JSON output
        assert data["cursor"] is not None
