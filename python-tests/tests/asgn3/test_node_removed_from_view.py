from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_node_removed_from_view(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        primary_client = fx.clients[0]
 
        r = primary_client.put("persist-key", "persist-value")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        conductor.crash_machine(2)
        new_view = conductor.get_view()
        conductor.broadcast_view(new_view)
 
        r = primary_client.get("persist-key")
        assert r.status_code == 200, f"expected 200 after node removal, got {r.status_code}"
        assert r.text == "persist-value", f"expected 'persist-value', got '{r.text}'"
 
        r = primary_client.put("new-key", "new-value")
        assert r.status_code == 200, f"expected 200 on put after node removal, got {r.status_code}"
 
        r = primary_client.get("new-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "new-value", f"expected 'new-value', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

