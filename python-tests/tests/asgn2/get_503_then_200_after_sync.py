from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def get_503_then_200_after_sync(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST 503 THEN 200 AFTER SYNC")

        # partition the nodes
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        client_a = KVSMultiClient(conductor)
        client_b = KVSMultiClient(conductor)

        # client_a writes to node 0
        r = client_a.put(0, "mykey", "myvalue")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )

        # client_a reads from node 0 — gets cookie with causal context
        r = client_a.get(0, "mykey")
        assert r.status_code == 200, (
            f"expected 200 for get on node 0, got {r.status_code}"
        )

        # client_a asks node 1 — should 503 because node 1 doesn't have it yet
        r = client_a.get(1, "mykey", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 from node 1 while partitioned, got {r.status_code}"
        )

        # heal the partition
        conductor.partition([0, 1], conductor.base_net_name)

        # wait for sync
        fx.sleep_for_sync()

        # now node 1 should have the key and return 200
        r = client_b.get(1, "mykey")
        assert r.status_code == 200, (
            f"expected 200 from node 1 after sync, got {r.status_code}"
        )
        assert r.text == "myvalue", (
            f"expected 'myvalue', got '{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
