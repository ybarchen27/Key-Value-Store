from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_write_ordering(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        primary_client = fx.clients[0]
 
        r = primary_client.put("order-key", "first")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        r = primary_client.put("order-key", "second")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        r = primary_client.put("order-key", "third")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        r = primary_client.get("order-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "third", f"expected 'third', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

