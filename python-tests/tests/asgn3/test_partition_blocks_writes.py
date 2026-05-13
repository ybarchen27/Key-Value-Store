from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
import time


def test_partition_blocks_writes(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        primary_client = fx.clients[0]
        backup_client = fx.clients[1]
 
        conductor.partition_nodes([0], [1])
 
        r = primary_client.put("partition-key", "partition-value", timeout=5)
        assert r.status_code in (503, 200), f"unexpected status {r.status_code}"
 
        if r.status_code == 200:
            r2 = backup_client.get("partition-key")
            assert r2.status_code == 200, "if PUT succeeded, backup must have the value"
            assert r2.text == "partition-value"
 
        conductor.heal_partition()
        time.sleep(1)
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

