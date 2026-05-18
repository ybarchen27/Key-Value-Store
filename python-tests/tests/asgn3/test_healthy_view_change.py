import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
 
 
def test_healthy_view_change(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)
 
        primary_client = fx.clients[0]
 
        r = primary_client.put("before", "change")
        assert r.status_code == 200, f"pre-change PUT failed: {r.status_code}"
 
        full_view = conductor.get_view()
        new_view = {
            "defaultShard": [
                n for n in full_view["defaultShard"] if n["id"] != 2
            ]
        }
        fx.send_view(0, new_view)
        fx.send_view(1, new_view)
        time.sleep(1)
 
        r = primary_client.get("before")
        assert r.status_code == 200, (
            f"primary: expected 200 after view change, got {r.status_code}"
        )
        assert r.text == "change", f"expected 'change', got '{r.text}'"
 
        r = primary_client.put("after", "change")
        assert r.status_code == 200, f"post-change PUT failed: {r.status_code}"
 
        r = primary_client.get("after")
        assert r.status_code == 200, f"post-change GET failed: {r.status_code}"
        assert r.text == "change", f"expected 'change', got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
