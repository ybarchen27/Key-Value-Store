from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
 
 
def test_replication(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        primary_client = fx.clients[0]
 
        r = primary_client.put("replicated-key", "replicated-value")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        r = primary_client.get("replicated-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "replicated-value", f"expected 'replicated-value', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

