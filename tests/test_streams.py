"""End-to-end tests for streams.

These check that the CLI carries the stream messages between an adapter and
the engine in both directions: registering, appending, demand, subscribing,
items, acknowledgements, unsubscribing, closing and suspending on a stream.
The engine's decisions about streams are tested in the engine's own suite,
and the CLI's (idle timers, re-subscribing) in its own.

Each test drives the stand-in adapter directly, sending and receiving the
messages a real adapter would, with the producer and the consumer taking
turns over their own connections.
"""

from support.helpers import managed_worker
from support.manifest import workflow
from support.protocol import stride
from support.proxy import TCPProxy


def test_producer_error_closes_with_error_info(worker):
    """A stream closed with an error reaches a later subscriber with that error.

    The producer has finished before anyone subscribes, so the items and the
    closure come from what the engine kept. One subscription takes every
    other item through a stride; a second, with a window of one, is left
    open after its first item and unsubscribed.
    """
    targets = [workflow("test", "producer"), workflow("test", "consumer")]

    with worker(targets) as ctx:
        prod_resp = ctx.submit("test", "producer")
        prod_ex = ctx.executor.next_execute()
        prod_ex.conn.stream_register(prod_ex.execution_id, 0)
        for sequence, value in enumerate(["a", "b", "c"]):
            prod_ex.conn.stream_append(prod_ex.execution_id, 0, sequence, value)
        prod_ex.conn.stream_close(
            prod_ex.execution_id,
            0,
            error={"type": "ValueError", "message": "boom", "traceback": ""},
        )
        prod_ex.conn.complete(prod_ex.execution_id)
        ctx.result(prod_resp["runId"])

        cons_resp = ctx.submit("test", "consumer")
        cons_ex = ctx.executor.next_execute()
        cons_ex.conn.stream_subscribe(
            cons_ex.execution_id,
            subscription_id=1,
            producer_execution_id=prod_ex.execution_id,
            index=0,
            stride=stride(start=0, step=2),
        )
        items, closed = cons_ex.conn.drain_stream(subscription_id=1)

        assert [(item[0], item[1]["value"]) for item in items] == [(0, "a"), (2, "c")]
        assert closed["reason"] == "errored"
        assert closed["error"]["type"] == "ValueError"
        assert closed["error"]["message"] == "boom"

        cons_ex.conn.stream_subscribe(
            cons_ex.execution_id,
            subscription_id=2,
            producer_execution_id=prod_ex.execution_id,
            index=0,
            prefetch=1,
        )
        first = cons_ex.conn.recv_push("stream_items", subscription_id=2, timeout=5)
        assert [item[0] for item in first["items"]] == [0]
        cons_ex.conn.stream_unsubscribe(cons_ex.execution_id, 2)

        cons_ex.conn.complete(cons_ex.execution_id, value="done")
        assert ctx.result(cons_resp["runId"])["value"]["data"] == "done"


def test_backpressure_subscribe_unblocks_producer(worker):
    """A lockstep producer is granted one item's credit when a consumer subscribes and another when it acknowledges.

    The consumer is then told the stream closed once the producer closes it.
    """
    targets = [workflow("test", "producer"), workflow("test", "consumer")]

    with worker(targets, concurrency=2) as ctx:
        prod_resp = ctx.submit("test", "producer")
        prod_ex = ctx.executor.next_execute()
        prod_ex.conn.stream_register(prod_ex.execution_id, 0, buffer=0)

        ctx.submit("test", "consumer")
        cons_ex = ctx.executor.next_execute()
        cons_ex.conn.stream_subscribe(
            cons_ex.execution_id,
            subscription_id=1,
            producer_execution_id=prod_ex.execution_id,
            index=0,
        )
        first = prod_ex.conn.recv_push("stream_demand", timeout=5)
        assert first["n"] == 1

        prod_ex.conn.stream_append(prod_ex.execution_id, 0, 0, "hi")
        pushed = cons_ex.conn.recv_push("stream_items", subscription_id=1, timeout=5)
        assert [(item[0], item[1]["value"]) for item in pushed["items"]] == [(0, "hi")]

        cons_ex.conn.stream_ack(cons_ex.execution_id, 1, count=1, sequence=0)
        second = prod_ex.conn.recv_push("stream_demand", timeout=5)
        assert second["n"] == 1

        prod_ex.conn.stream_close(prod_ex.execution_id, 0)
        closed = cons_ex.conn.recv_push("stream_closed", subscription_id=1, timeout=5)
        assert closed["reason"] == "complete"
        assert "error" not in closed

        prod_ex.conn.complete(prod_ex.execution_id)
        cons_ex.conn.complete(cons_ex.execution_id)
        ctx.result(prod_resp["runId"])


def test_manifest_streams_propagates_to_execute(worker):
    """A workflow's stream settings in its manifest are sent with its execution.

    The settings go from the adapter's manifest, through the CLI's
    registration and the engine, and back to the adapter in ``execute``.
    """
    targets = [
        workflow("test", "producer", streams={"buffer": 5, "timeout_ms": 250}),
    ]

    with worker(targets) as ctx:
        ctx.submit("test", "producer")
        prod_ex = ctx.executor.next_execute()

        assert prod_ex.streams is not None
        assert prod_ex.streams.get("buffer") == 5
        assert prod_ex.streams.get("timeout_ms") == 250

        prod_ex.conn.complete(prod_ex.execution_id)


def test_lockstep_producer_is_released_when_its_consumer_suspends(worker):
    """A consumer that suspends waiting on a stream's next item gets the producer credit for it, and resumes when it lands.

    The consumer suspends without acknowledging the item it took, so its
    subscription no longer asks for anything; its wait is what has to.
    """
    targets = [workflow("test", "producer"), workflow("test", "consumer")]

    with worker(targets, concurrency=3) as ctx:
        ctx.submit("test", "producer")
        prod_ex = ctx.executor.next_execute()
        stream = prod_ex.conn.stream_register(prod_ex.execution_id, 0, buffer=0)

        ctx.submit("test", "consumer")
        cons_ex = ctx.executor.next_execute()
        cons_ex.conn.stream_subscribe(
            cons_ex.execution_id, subscription_id=1, stream_id=stream["id"]
        )
        assert prod_ex.conn.recv_push("stream_demand", timeout=2)["n"] == 1
        prod_ex.conn.stream_append(prod_ex.execution_id, 0, 0, "v0")
        cons_ex.conn.recv_push("stream_items", subscription_id=1, timeout=2)

        # Took item 0 and wants item 1; nothing arrives, so it suspends.
        cons_ex.conn.suspend(cons_ex.execution_id, stream_wait=(stream["id"], 1))

        # The producer has to be granted the credit for sequence 1.
        assert prod_ex.conn.recv_push("stream_demand", timeout=2)["n"] >= 1
        prod_ex.conn.stream_append(prod_ex.execution_id, 0, 1, "v1")

        cons2 = ctx.executor.next_execute()
        assert cons2.target == "consumer"
        cons2.conn.complete(cons2.execution_id)
        prod_ex.conn.stream_close(prod_ex.execution_id, 0)
        prod_ex.conn.complete(prod_ex.execution_id, value="done")


def test_consumer_resubscribes_after_its_worker_reconnects(
    worker, engine, project_id, tmp_path
):
    """A consumer whose worker loses its connection is sent every item exactly once, in order, after it reconnects.

    The consumer's worker reaches the engine through a proxy whose
    connections are cut once the consumer has taken some items. The engine
    counts what it sends while the worker is away as delivered, so the
    missed items only arrive because the CLI subscribes again after
    reconnecting and says how far the consumer had got.
    """
    targets = [
        workflow("test", "producer", requires={"role": ["producer"]}),
        workflow("test", "consumer", requires={"role": ["consumer"]}),
    ]

    with worker(targets, provides={"role": ["producer"]}) as ctx:
        proxy = TCPProxy("127.0.0.1", engine.port)
        try:
            with managed_worker(
                targets,
                f"{project_id}.localhost:{proxy.port}",
                tmp_path / "consumer-worker",
                provides={"role": ["consumer"]},
            ) as consumer_executor:
                prod_resp = ctx.submit("test", "producer")
                prod_ex = ctx.executor.next_execute()
                stream = prod_ex.conn.stream_register(prod_ex.execution_id, 0)

                cons_resp = ctx.submit("test", "consumer")
                cons_ex = consumer_executor.next_execute()
                cons_ex.conn.stream_subscribe(
                    cons_ex.execution_id, subscription_id=1, stream_id=stream["id"]
                )

                prod_ex.conn.stream_append(prod_ex.execution_id, 0, 0, "v0")
                prod_ex.conn.stream_append(prod_ex.execution_id, 0, 1, "v1")
                before = []
                while len(before) < 2:
                    pushed = cons_ex.conn.recv_push(
                        "stream_items", subscription_id=1, timeout=5
                    )
                    before.extend(pushed["items"])
                cons_ex.conn.stream_ack(cons_ex.execution_id, 1, count=2, sequence=1)

                # The worker waits a moment before connecting again, so these
                # are sent while it's away.
                proxy.disconnect()
                for sequence in (2, 3, 4):
                    prod_ex.conn.stream_append(
                        prod_ex.execution_id, 0, sequence, f"v{sequence}"
                    )
                prod_ex.conn.stream_close(prod_ex.execution_id, 0)
                prod_ex.conn.complete(prod_ex.execution_id, value="produced")

                after, closed = cons_ex.conn.drain_stream(subscription_id=1, timeout=20)

                received = [(item[0], item[1]["value"]) for item in before + after]
                assert received == [(n, f"v{n}") for n in range(5)]
                assert closed["reason"] == "complete"

                cons_ex.conn.complete(cons_ex.execution_id, value="consumed")
                assert (
                    ctx.result(cons_resp["runId"], timeout=20)["value"]["data"]
                    == "consumed"
                )
                assert ctx.result(prod_resp["runId"])["value"]["data"] == "produced"
        finally:
            proxy.close()


def test_producer_loses_nothing_when_its_worker_reconnects(
    worker, engine, project_id, tmp_path
):
    """Every item reaches the consumer, once and in order, however often the producer's worker loses its connection.

    The producer's worker reaches the engine through a proxy whose
    connections are cut while items are on their way, and again straight
    after the stream is closed and the result given. The engine never says
    what it missed, so it only gets it because the CLI sends again whatever
    the engine hasn't confirmed.
    """
    targets = [
        workflow("test", "producer", requires={"role": ["producer"]}),
        workflow("test", "consumer", requires={"role": ["consumer"]}),
    ]
    count = 3000

    with worker(targets, provides={"role": ["consumer"]}) as ctx:
        proxy = TCPProxy("127.0.0.1", engine.port)
        try:
            with managed_worker(
                targets,
                f"{project_id}.localhost:{proxy.port}",
                tmp_path / "producer-worker",
                provides={"role": ["producer"]},
            ) as producer_executor:
                prod_resp = ctx.submit("test", "producer")
                prod_ex = producer_executor.next_execute()
                stream = prod_ex.conn.stream_register(prod_ex.execution_id, 0)

                ctx.submit("test", "consumer")
                cons_ex = ctx.executor.next_execute()
                cons_ex.conn.stream_subscribe(
                    cons_ex.execution_id, subscription_id=1, stream_id=stream["id"]
                )

                for sequence in range(count):
                    prod_ex.conn.stream_append(
                        prod_ex.execution_id, 0, sequence, sequence
                    )
                    if sequence in (500, 2500):
                        proxy.disconnect()
                prod_ex.conn.stream_close(prod_ex.execution_id, 0)
                prod_ex.conn.complete(prod_ex.execution_id, value="produced")
                proxy.disconnect()

                items, closed = cons_ex.conn.drain_stream(subscription_id=1, timeout=30)
                assert [item[0] for item in items] == list(range(count))
                assert closed["reason"] == "complete"
                cons_ex.conn.complete(cons_ex.execution_id)

                result = ctx.result(prod_resp["runId"], timeout=20)
                assert result["value"]["data"] == "produced"
        finally:
            proxy.close()
