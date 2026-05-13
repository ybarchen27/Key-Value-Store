import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

def test_503_recovers_after_view_change(conductor: ClusterConductor, dir, log: Logger):
    """
    After ping_node correctly returns 503 for a dead primary, a subsequent
    view change that removes the dead primary must let the new primary
    serve writes directly (no more 503, no more redirect).
    """
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        backup_client = fx.clients[1]

        # crash primary without view change and confirm 503
        conductor.crash_machine(0)

        r = backup_client.put("k", "v1")
        assert r.status_code == 503, f"expected 503 before view change, got {r.status_code}"

        # build new view without the crashed node and send to survivors
        full_view = conductor.get_view()
        new_view = {
            "defaultShard": [
                n for n in full_view["defaultShard"] if n["id"] != 0
            ]
        }
        fx.send_view(1, new_view)
        fx.send_view(2, new_view)

        # node 1 is now primary in the new view so PUT must succeed now
        start = time.time()
        r = backup_client.put("k", "v2")
        elapsed = time.time() - start

        assert elapsed < 3.0, f"PUT after view change took {elapsed:.2f}s"
        assert r.status_code == 200, (
            f"expected 200 after view change promoted node 1, got {r.status_code} "
            f"(still 503 means state didn't refresh; 307 means it thinks it's not primary)"
        )

        r = backup_client.get("k")
        if r.status_code == 307:
            r = backup_client.get("k")
        assert r.status_code == 200
        assert r.text == "v2", f"expected 'v2', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"