import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

BLOCK_PROBE_TIMEOUT = 3.0


def test_replicate_blocks_until_view_change(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        r = primary_client.put("baseline", "ok")
        assert r.status_code == 200, f"baseline PUT failed: {r.status_code}"

        conductor.crash_machine(2)

        start = time.time()
        r = primary_client.put("after-crash", "value", timeout=BLOCK_PROBE_TIMEOUT)
        elapsed = time.time() - start

        assert r.status_code != 200, (
            f"primary acked a write ({r.status_code}) it could not replicate to "
            f"node 2, which is still in the view -- violates strong consistency"
        )
        assert elapsed >= BLOCK_PROBE_TIMEOUT - 0.5, (
            f"PUT returned too quickly ({elapsed:.2f}s); expected it to block "
            f"while node 2 is unreachable and still in the view"
        )

        full_view = conductor.get_view()
        new_view = {
            "defaultShard": [
                n for n in full_view["defaultShard"] if n["id"] != 2
            ]
        }
        fx.send_view(0, new_view)
        fx.send_view(1, new_view)
        time.sleep(1)

        r = primary_client.put("after-crash", "value")
        assert r.status_code == 200, (
            f"after view change excluding dead node, expected 200, got {r.status_code}"
        )

        r = primary_client.get("after-crash")
        assert r.status_code == 200 and r.text == "value", (
            f"primary missing value after recovery: status={r.status_code} body='{r.text}'"
        )
        
        r = primary_client.get("baseline")
        assert r.status_code == 200 and r.text == "ok", (
            f"baseline broken after crash: status={r.status_code} body='{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"