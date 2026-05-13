from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_backup_get_redirect(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        primary_client = fx.clients[0]
        backup_client = fx.clients[1]
 
        r = primary_client.put("get-redirect-key", "get-redirect-value")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        r = primary_client.get("get-redirect-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "get-redirect-value", f"expected 'get-redirect-value', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

