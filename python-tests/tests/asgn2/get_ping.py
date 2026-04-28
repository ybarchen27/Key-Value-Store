import os
import time
import threading

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def get_ping(conductor: ClusterConductor, dir, log: Logger):
    """
    Basic ping returns 200 with empty body on a fully set-up node.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())
        client = fx.clients[0]

        r = client.ping()
        assert r.status_code == 200, (
            f"expected 200 for ping, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body, got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"


def get_ping_before_view(conductor: ClusterConductor, dir, log: Logger):
    """
    Ping is the readiness signal, so it has to work BEFORE the node has
    received a view, otherwise a client could never confirm the node
    is ready to receive the view broadcast.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        # deliberately do NOT broadcast a view
        client = fx.clients[0]

        r = client.ping()
        assert r.status_code == 200, (
            f"ping before view should return 200, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body, got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"


def get_ping_all_nodes(conductor: ClusterConductor, dir, log: Logger):
    """
    Every replica in the view must independently respond 200 to ping.
    """
    with KVSTestFixture(conductor, dir, log, node_count=4) as fx:
        fx.broadcast_view(conductor.get_view())

        for i, client in enumerate(fx.clients):
            r = client.ping()
            assert r.status_code == 200, (
                f"node {i} expected 200 for ping, got {r.status_code}"
            )
            assert r.text == "", (
                f"node {i} expected empty body, got '{r.text}'"
            )

        conductor.dump_all_container_logs(dir)

    return True, "ok"


def get_ping_within_n_seconds(conductor: ClusterConductor, dir, log: Logger):
    """
    Spec: The service MUST return an HTTP response with a status code
    of 200 and an empty body within a timely manner (at most N seconds
    from receiving the request).
    """
    N = int(os.environ.get("N", 10))

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        start = time.monotonic()
        r = client.ping()
        elapsed = time.monotonic() - start

        assert r.status_code == 200, (
            f"expected 200 for ping, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body, got '{r.text}'"
        assert elapsed <= N, (
            f"ping took {elapsed:.2f}s, spec requires <= N ({N}s)"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"


def get_ping_concurrent(conductor: ClusterConductor, dir, log: Logger):
    """
    Spec: Your replica MUST adhere to the spec even when multiple
    clients send requests to your replica at once.

    Using multiple threads to simulate multiple clients.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        results = []
        results_lock = threading.Lock()

        def hammer():
            r = client.ping()
            with results_lock:
                results.append((r.status_code, r.text))

        threads = [threading.Thread(target=hammer) for _ in range(25)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        assert len(results) == 25, (
            f"expected 25 results, got {len(results)}"
        )
        for i, (status, body) in enumerate(results):
            assert status == 200, (
                f"concurrent ping #{i} expected 200, got {status}"
            )
            assert body == "", (
                f"concurrent ping #{i} expected empty body, got '{body}'"
            )

        conductor.dump_all_container_logs(dir)

    return True, "ok"


def get_ping_after_view_change(conductor: ClusterConductor, dir, log: Logger):
    """
    Spec: when a new node comes online, the current view is broadcast,
    and clients wait until all replicas reply 200 to /ping before
    issuing further requests.

    This test mimics that flow: broadcast view, then ping every node.
    """
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        fx.broadcast_view(conductor.get_view())

        # the spec's readiness check: every replica must answer 200
        for i, client in enumerate(fx.clients):
            r = client.ping()
            assert r.status_code == 200, (
                f"node {i} not ready after view broadcast: got {r.status_code}"
            )
            assert r.text == "", (
                f"node {i} expected empty body, got '{r.text}'"
            )

        conductor.dump_all_container_logs(dir)

    return True, "ok"