from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

def test_get_200_sets_cookie(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
 
        #checks if the cookie is set accordingly
        r = client.put("alice", "bob smells")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        r = client.get("alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
        assert "Set-Cookie" in r.headers, (
            f"expected Set-Cookie header in response, got {dict(r.headers)}"
        )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
