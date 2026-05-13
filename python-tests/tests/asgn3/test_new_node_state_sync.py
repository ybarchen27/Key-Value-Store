from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
import time


def test_new_node_state_sync(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        primary_client = fx.clients[0]

        r = primary_client.put("sync-key", "sync-value")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        conductor.spawn_node()
        new_view = conductor.get_view()
        conductor.broadcast_view(new_view)

        time.sleep(2)

        new_client = fx.clients[2]

        r = new_client.get("sync-key")
        assert r.status_code in (200, 307), f"expected 200 or 307, got {r.status_code}"

        if r.status_code == 307:
            r = new_client.get("sync-key")
            assert r.status_code == 200, f"expected 200 after redirect, got {r.status_code}"

        assert r.text == "sync-value", f"expected 'sync-value', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"
