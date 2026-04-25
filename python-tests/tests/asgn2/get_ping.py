from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

def test_get_ping(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
 
        #checks for ping
        r = client.ping()
        assert r.status_code == 200, (
            f"expected 200 for ping, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body, got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
 
