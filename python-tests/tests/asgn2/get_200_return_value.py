from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
 
 
def test_get_200_returns_value(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
 
        #checks if value is returned
        r = client.put("alice", "bob smells")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        r = client.get("alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
        assert r.text == "bob smells", (
            f"expected 'bob smells', got '{r.text}'"
        )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
