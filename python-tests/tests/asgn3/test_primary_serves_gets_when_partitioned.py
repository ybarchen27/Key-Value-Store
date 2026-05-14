import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_primary_serves_gets_when_partitioned(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        r = primary_client.put("key1", "value1")
        assert r.status_code == 200, f"PUT failed: {r.status_code}"

        r = primary_client.put("key2", "value2")
        assert r.status_code == 200, f"PUT failed: {r.status_code}"

        conductor.partition_nodes([0], [1, 2])

        start = time.time()
        r = primary_client.get("key1")
        elapsed = time.time() - start

        assert r.status_code == 200, (
            f"primary: expected 200 for GET while partitioned, got {r.status_code} — "
            f"primary must still serve reads even when isolated from backups"
        )
        assert r.text == "value1", f"expected 'value1', got '{r.text}'"
        assert elapsed < 3.0, f"GET took {elapsed:.2f}s while partitioned"

        r = primary_client.get("key2")
        assert r.status_code == 200, f"primary: expected 200 for key2, got {r.status_code}"
        assert r.text == "value2", f"expected 'value2', got '{r.text}'"

        r = primary_client.get("doesnotexist")
        assert r.status_code == 404, (
            f"primary: expected 404 for missing key while partitioned, got {r.status_code}"
        )

        conductor.heal_partition()
        time.sleep(1)
        conductor.dump_all_container_logs(dir)

    return True, "ok"
