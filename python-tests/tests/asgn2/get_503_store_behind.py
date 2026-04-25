from provided_tests.utils.kvs_multi_client import KVSMultiClient
 
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
 
 
def test_get_503_store_behind(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        fx.broadcast_view(conductor.get_view())
 
        # partition the two servers so they cannot talk
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
 
        conductor.describe_cluster()
 
        client_a = KVSMultiClient(conductor)
        client_b = KVSMultiClient(conductor)
 
        
        r = client_a.put(0, "alice", "version 1")
        assert r.status_code == 200, (
            f"expected 200 for first put, got {r.status_code}"
        )
 
        
        r = client_a.put(0, "alice", "version 2")
        assert r.status_code == 200, (
            f"expected 200 for second put, got {r.status_code}"
        )
 
        #client b reads "version 2" from node 0
        r = client_b.get(0, "alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
        assert r.text == "version 2", (
            f"expected 'version 2', got '{r.text}'"
        )
 
        #client b aks node 1 for "alice" node 1 has nothing
        r = client_b.get(1, "alice", timeout=10)
        assert r.status_code == 503, ( 
            f"expected 503 for causally stale get, got {r.status_code}"
        ) #node 1 returns 503 because client b has newer "version 2" returning something older would be a violation of casulity
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
