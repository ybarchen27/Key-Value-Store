from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSClient, KVSTestFixture
from provided_tests.utils.util import Logger
import time


def ping_returns_200(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.ping()
        assert r.status_code == 200, (
            f"expected ping status code to be 200, got {r.status_code}"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def ping_returns_empty_body(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.ping()
        assert r.text == "" or r.content == b"", (
            f"expected ping body to be empty, got {r.text!r}"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def ping_responds_within_timeout(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        start = time.monotonic()
        r = client.ping()
        elapsed = time.monotonic() - start
        assert r.status_code == 200, (
            f"expected ping status code to be 200, got {r.status_code}"
        )
        assert elapsed <= 5.0, (
            f"expected ping to respond within 5 seconds, took {elapsed:.2f}s"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def ping_is_repeatable(conductor: ClusterConductor, dir, log: Logger):
    """Ping should return 200 consistently across multiple calls."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        for i in range(5):
            r = client.ping()
            assert r.status_code == 200, (
                f"expected ping status code to be 200 on call {i + 1}, got {r.status_code}"
            )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def ping_concurrent(conductor: ClusterConductor, dir, log: Logger):
    """All concurrent ping requests should return 200."""
    import threading

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        results = []
        errors = []

        def do_ping():
            try:
                r = client.ping()
                results.append(r.status_code)
            except Exception as e:
                errors.append(str(e))

        threads = [threading.Thread(target=do_ping) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"ping raised exceptions: {errors}"
        assert all(code == 200 for code in results), (
            f"expected all concurrent pings to return 200, got {results}"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"
