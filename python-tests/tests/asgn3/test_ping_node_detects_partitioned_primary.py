import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_ping_node_detects_partitioned_primary(conductor: ClusterConductor, dir, log: Logger):
    """
    When the primary is partitioned from a backup, the backup's ping_node call times out 
    and redirect_to_primary returns 503. Verifies the 0.3s ping_node timeout fires correctly on a
    hanging connection.

    Partition node 0 (primary) from node 1 (backup). External client can
    still reach node 1. PUT to node 1 must 503 quickly, not hang.
    """
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]
        backup_client = fx.clients[1]

        r = primary_client.put("k", "v0")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        conductor.partition_nodes([0, 2], [1])

        start = time.time()
        r = backup_client.put("k", "v1")
        elapsed = time.time() - start

        assert elapsed < 3.0, f"backup hung for {elapsed:.2f}s on partitioned primary"
        assert r.status_code == 503, f"expected 503, got {r.status_code}"

        conductor.heal_partition()
        time.sleep(1)
        conductor.dump_all_container_logs(dir)

    return True, "ok"