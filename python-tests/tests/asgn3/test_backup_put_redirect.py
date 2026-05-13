from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_backup_put_redirect(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        backup_client = fx.clients[1]
        primary_client = fx.clients[0]
 
        r = backup_client.put("redirect-key", "redirect-value")
        assert r.status_code == 200, f"expected 200 after redirect, got {r.status_code}"
 
        r = primary_client.get("redirect-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "redirect-value", f"expected 'redirect-value', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

