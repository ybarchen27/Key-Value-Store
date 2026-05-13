from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_write_ordering(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        primary_client = fx.clients[0]

        r = primary_client.put("order-key", "first")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = primary_client.put("order-key", "second")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = primary_client.put("order-key", "third")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        for i, client in enumerate(fx.clients):
            r = client.get("order-key")
            assert r.status_code in (200, 307), f"node {i}: expected 200 or 307, got {r.status_code}"
            if r.status_code == 307:
                r = client.get("order-key")
                assert r.status_code == 200, f"node {i}: expected 200 after redirect, got {r.status_code}"
            assert r.text == "third", f"node {i}: expected 'third', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"
