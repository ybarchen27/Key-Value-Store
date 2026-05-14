import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_view_ip_change(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        r = primary_client.put("before", "rebroadcast")
        assert r.status_code == 200, f"pre-rebroadcast PUT failed: {r.status_code}"

        start = time.time()
        fx.broadcast_view(view)
        elapsed = time.time() - start

        assert elapsed < 5.0, (
            f"rebroadcast of same view took {elapsed:.2f}s — "
            f"nodes must ack an IP-change view within N seconds"
        )

        time.sleep(1)

        r = primary_client.get("before")
        assert r.status_code == 200, (
            f"primary: expected 200 after rebroadcast, got {r.status_code}"
        )
        assert r.text == "rebroadcast", f"expected 'rebroadcast', got '{r.text}'"

        r = primary_client.put("after", "rebroadcast")
        assert r.status_code == 200, f"post-rebroadcast PUT failed: {r.status_code}"

        conductor.crash_machine(0)

        new_view = {
            "defaultShard": [
                n for n in conductor.get_view()["defaultShard"] if n["id"] != 0
            ]
        }
        fx.send_view(1, new_view)
        fx.send_view(2, new_view)
        time.sleep(1)

        new_primary_client = fx.clients[1]

        r = new_primary_client.get("before")
        assert r.status_code == 200, (
            f"new primary: expected 200 for 'before', got {r.status_code} — "
            f"replication may have broken during rebroadcast"
        )
        assert r.text == "rebroadcast", f"expected 'rebroadcast', got '{r.text}'"

        r = new_primary_client.get("after")
        assert r.status_code == 200, (
            f"new primary: expected 200 for 'after', got {r.status_code}"
        )
        assert r.text == "rebroadcast", f"expected 'rebroadcast', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"
