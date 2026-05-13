from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_backup_crash(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        for client in fx.clients:
            client.send_view(view)
 
        primary_client = fx.clients[0]
 
        r = primary_client.put("backup-crash-key", "value1")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
 
        conductor.crash_machine(2)
        new_view = conductor.get_view()
        conductor.broadcast_view(new_view)
 
        r = primary_client.put("backup-crash-key2", "value2")
        assert r.status_code == 200, f"expected 200 after backup crash, got {r.status_code}"
 
        r = primary_client.get("backup-crash-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "value1", f"expected 'value1', got '{r.text}'"
 
        r = primary_client.get("backup-crash-key2")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "value2", f"expected 'value2', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

