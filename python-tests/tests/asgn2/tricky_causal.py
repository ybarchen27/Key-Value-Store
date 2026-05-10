from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def tricky_causal(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST TRICKY CAUSAL")

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        alice = KVSMultiClient(conductor)
        bob = KVSMultiClient(conductor)
        carol = KVSMultiClient(conductor)

        r = alice.put(0, "k1", "v1")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = alice.put(0, "k2", "v2")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = alice.put(0, "k3", "v3")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = bob.get(0, "k3")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "v3", f"expected 'v3', got '{r.text}'"

        r = bob.put(1, "k4", "v4")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = carol.get(1, "k4")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "v4", f"expected 'v4', got '{r.text}'"

        r = carol.get(1, "k1", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 for k1 from node 1 (partitioned), got {r.status_code}"
        )

        r = carol.get(1, "k2", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 for k2 from node 1 (partitioned), got {r.status_code}"
        )

        r = carol.get(1, "k3", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 for k3 from node 1 (partitioned), got {r.status_code}"
        )

        conductor.partition([0, 1], conductor.base_net_name)

        fx.sleep_for_sync()

        fresh = KVSMultiClient(conductor)

        r = fresh.get(1, "k1")
        assert r.status_code == 200, (
            f"expected 200 for k1 from node 1 after sync, got {r.status_code}"
        )
        assert r.text == "v1", f"expected 'v1', got '{r.text}'"

        r = fresh.get(1, "k2")
        assert r.status_code == 200, (
            f"expected 200 for k2 from node 1 after sync, got {r.status_code}"
        )
        assert r.text == "v2", f"expected 'v2', got '{r.text}'"

        r = fresh.get(1, "k3")
        assert r.status_code == 200, (
            f"expected 200 for k3 from node 1 after sync, got {r.status_code}"
        )
        assert r.text == "v3", f"expected 'v3', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"
