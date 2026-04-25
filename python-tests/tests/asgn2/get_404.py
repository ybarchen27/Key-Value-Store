from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

def test_get_404(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
 
        #tests if a missing key gets 404 error code
        r = client.get("alice")
        assert r.status_code == 404, (
            f"expected 404 for missing key, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body, got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
