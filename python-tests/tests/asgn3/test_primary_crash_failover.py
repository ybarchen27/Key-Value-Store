from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_primary_crash_failover(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        primary_client = fx.clients[0]
 
        r = primary_client.put("before-crash", "original")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        conductor.crash_machine(0)
        new_view = conductor.get_view()
        conductor.broadcast_view(new_view)
 
        new_primary_client = fx.clients[1]
 
        r = new_primary_client.get("before-crash")
        assert r.status_code == 200, f"expected 200 from new primary, got {r.status_code}"
        assert r.text == "original", f"expected 'original', got '{r.text}'"
 
        r = new_primary_client.put("after-crash", "new-value")
        assert r.status_code == 200, f"expected 200 for new put, got {r.status_code}"
 
        r = new_primary_client.get("after-crash")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "new-value", f"expected 'new-value', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

