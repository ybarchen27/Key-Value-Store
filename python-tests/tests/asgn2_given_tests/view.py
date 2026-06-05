from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSClient, KVSTestFixture
from provided_tests.utils.util import Logger
import time


def _make_view(fx) -> dict:
    """Build a valid view from the fixture's node addresses."""
    return {
        "defaultShard": [
            {"address": "100.100.100.100", "id": i + 1}
            for i, _ in enumerate(fx.clients)
        ]
    }


def view_returns_200(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        view = _make_view(fx)
        r = fx.clients[0].send_view(view)
        assert r.status_code == 200, (
            f"expected view status code to be 200, got {r.status_code}"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def view_returns_empty_body(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        view = _make_view(fx)
        r = fx.clients[0].send_view(view)
        assert r.text == "" or r.content == b"", (
            f"expected view body to be empty, got {r.text!r}"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def view_responds_within_timeout(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        view = _make_view(fx)
        start = time.monotonic()
        r = fx.clients[0].send_view(view)
        elapsed = time.monotonic() - start
        assert r.status_code == 200, (
            f"expected view status code to be 200, got {r.status_code}"
        )
        assert elapsed <= 5.0, (
            f"expected view to respond within 5 seconds, took {elapsed:.2f}s"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def view_is_idempotent(conductor: ClusterConductor, dir, log: Logger):
    """Calling PUT /view multiple times with the same payload should always return 200."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        view = _make_view(fx)
        for i in range(3):
            r = fx.clients[0].send_view(view)
            assert r.status_code == 200, (
                f"expected view status code to be 200 on call {i + 1}, got {r.status_code}"
            )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def view_id_must_be_integer(conductor: ClusterConductor, dir, log: Logger):
    """Sending id as a string instead of an integer should not be accepted."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        bad_view = {
            "defaultShard": [
                {"address": fx.clients[0].address, "id": "1"}  # id is a string, not int
            ]
        }
        r = fx.clients[0].send_view(bad_view)
        assert r.status_code != 200, (
            f"expected non-200 when id is a string, got {r.status_code}"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"


def view_data_persists_after_view_update(conductor: ClusterConductor, dir, log: Logger):
    """Keys stored before a view update should still be retrievable afterward."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put("persist-key", "persist-value")
        assert r.status_code == 200, (
            f"expected put status code to be 200, got {r.status_code}"
        )
        view = _make_view(fx)
        r = client.send_view(view)
        assert r.status_code == 200, (
            f"expected view status code to be 200, got {r.status_code}"
        )
        r = client.get("persist-key")
        assert r.status_code == 200, (
            f"expected get status code to be 200 after view update, got {r.status_code}"
        )
        assert r.text == "persist-value", (
            f"expected 'persist-value' after view update, got {r.text!r}"
        )
        conductor.dump_all_container_logs(dir)
    return True, "ok"
