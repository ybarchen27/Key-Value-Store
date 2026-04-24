from provided_tests.utils.kvs_multi_client import KVSMultiClient
 
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
 
 
def test_get_503_store_empty(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        fx.broadcast_view(conductor.get_view())
 
        
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
 
        conductor.describe_cluster()
 
        client_a = KVSMultiClient(conductor)
        client_b = KVSMultiClient(conductor)
 
        
        r = client_a.put(0, "alice", "bob smells")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        
        r = client_b.get(0, "alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
 
        
        r = client_b.get(1, "alice", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 for causally stale get, got {r.status_code}"
        )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
 
