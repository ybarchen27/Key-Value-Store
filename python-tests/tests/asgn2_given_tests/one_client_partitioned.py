# Based on a lamport diagram from section
# Adapted from TypeScript by Claude

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def one_client_partitioned(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        fx.broadcast_view(conductor.get_view())
        
        log("\n> TEST ONE CLIENT PARTITIONED: server should 503 if client has seen a newer value")

        # partition s1 and s2 from each other
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
        conductor.describe_cluster()

        client = KVSMultiClient(conductor)

        r = client.put(0, "x", "1")
        assert r.status_code == 200, (
            f"expected 200 for put x=1 on n0, got {r.status_code}"
        )

        r = client.put(0, "x", "2")
        assert r.status_code == 200, (
            f"expected 200 for put x=2 on n0, got {r.status_code}"
        )

        r = client.put(1, "x", "3")
        assert r.status_code == 200, (
            f"expected 200 for put x=3 on n1, got {r.status_code}"
        )

        r = client.put(1, "x", "4")
        assert r.status_code == 200, (
            f"expected 200 for put x=4 on n1, got {r.status_code}"
        )

        # client has seen x=4 on n1, but n0 is partitioned and hasn't synced;
        # n0 cannot satisfy the causal dependency → 503
        r = client.get(0, "x")
        assert r.status_code == 503, (
            f"expected 503 for get x on n0, got {r.status_code}"
        )

        conductor.dump_all_container_logs(dir)
        return True, "ok"
