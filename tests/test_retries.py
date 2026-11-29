"""Tests that the CLI carries retries between an adapter and the engine: a
workflow's retry settings from its manifest, and an error's ``retryable``
flag.

When and how often the engine retries is tested in the engine's own suite,
and the CLI's reporting of errors in the CLI's.
"""

from support.manifest import workflow


def test_retry_on_error(worker):
    """A failed attempt is retried by a new execution, and the run's result is
    what the retry returned.
    """
    targets = [
        workflow(
            "test",
            "flaky",
            retries={"limit": 1, "backoff_min_ms": 0, "backoff_max_ms": 0},
        )
    ]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "flaky")

        # First attempt: fail
        ex0 = ctx.executor.next_execute()
        ex0.conn.fail(ex0.execution_id, "RuntimeError", "transient failure")

        # Retry: succeed (fresh connection)
        ex1 = ctx.executor.next_execute()
        assert ex1.execution_id != ex0.execution_id
        ex1.conn.complete(ex1.execution_id, value="recovered")

        result = ctx.result(resp["runId"])
        assert result["type"] == "value"
        assert result["value"]["data"] == "recovered"


def test_retry_not_retryable(worker):
    """An error reported as not retryable is the run's result, despite a retry
    limit.
    """
    targets = [
        workflow(
            "test",
            "non_retryable",
            retries={"limit": 3, "backoff_min_ms": 0, "backoff_max_ms": 0},
        )
    ]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "non_retryable")

        ex0 = ctx.executor.next_execute()
        ex0.conn.fail(ex0.execution_id, "ValueError", "bad input", retryable=False)

        # No retry should happen — result should be the error directly
        result = ctx.result(resp["runId"])
        assert result["type"] == "error"
        assert result["error"]["type"] == "ValueError"
