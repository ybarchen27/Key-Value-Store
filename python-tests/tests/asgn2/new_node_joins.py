from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger
 
 
def new_node_joins(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=1) as fx:
        # start with only 2 nodes
        view_2 = {"defaultShard": conductor.get_view()["defaultShard"][:2]}
        fx.broadcast_view(view_2)
 
        client = KVSMultiClient(conductor)
 
        log("\n> TEST NEW NODE JOINS")
 
        r = client.put(0, "key1", "value1")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        r = client.put(1, "key2", "value2")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        fx.sleep_for_sync()
 
        log("\n> BROADCASTING NEW VIEW WITH NODE 2")
        fx.broadcast_view(conductor.get_view())
 
        fx.sleep_for_sync()
 
        fresh_client = KVSMultiClient(conductor)
 
        r = fresh_client.get(2, "key1")
        assert r.status_code == 200, (
            f"expected 200 from new node for key1, got {r.status_code}"
        )
        assert r.text == "value1", (
            f"expected 'value1', got '{r.text}'"
        )
 
        r = fresh_client.get(2, "key2")
        assert r.status_code == 200, (
            f"expected 200 from new node for key2, got {r.status_code}"
        )
        assert r.text == "value2", (
            f"expected 'value2', got '{r.text}'"
        )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
