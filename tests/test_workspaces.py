"""Tests that the CLI carries workspaces between commands, workers and the
engine: a workspace created with ``coflux workspaces create --base``, a
worker in each workspace, and a re-run read back through the derived
workspace.

What the engine does with workspaces (pausing, archiving, inheritance) is
tested in the engine's own suite, and the ``workspaces`` commands in the
CLI's.
"""

from support import cli
from support.manifest import workflow


def test_rerun_step_in_derived_workspace(worker):
    """A step run in a base workspace can be re-run in a workspace derived from
    it, by a worker in that workspace.
    """
    targets = [workflow("test", "main")]

    # Step 1: Run workflow in "base" workspace
    with worker(targets, workspace="base") as ctx_base:
        resp = ctx_base.submit("test", "main")
        run_id = resp["runId"]

        ex0 = ctx_base.executor.next_execute()
        ex0.conn.complete(ex0.execution_id, value="original")

        result = ctx_base.result(run_id)
        assert result["value"]["data"] == "original"

        # Get the step ID
        data = ctx_base.inspect(run_id)
        step_ids = list(data["steps"].keys())
        assert len(step_ids) == 1
        step_id = step_ids[0]

        saved_host = ctx_base.host

    # Step 2: Create "derived" workspace inheriting from "base"
    cli.workspaces_create("derived", base="base", host=saved_host, workspace="derived")

    # Step 3: Start worker in "derived", re-run the step there
    with worker(targets, workspace="derived") as ctx_derived:
        rerun_resp = ctx_derived.rerun(step_id)
        assert rerun_resp["attempt"] > 1

        ex0 = ctx_derived.executor.next_execute()
        assert ex0.target == "main"
        ex0.conn.complete(ex0.execution_id, value="rerun-in-derived")

        result = ctx_derived.result(run_id)
        assert result["value"]["data"] == "rerun-in-derived"
