import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

PUT_TIMEOUT = 5.0


def test_replicate_skips_dead_backup(conductor: ClusterConductor, dir, log: Logger):
    """
    Exposes the infinite-retry bug in replicate_to_all.

    If replicate_to_all loops forever on a dead backup, the primary will
    never respond to the client. This test crashes node 2 without a view
    change, then PUTs to the primary and times how long it takes. It then
    promotes node 1 to verify it received the write before node 2 died.
    """
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        r = primary_client.put("baseline", "ok")
        assert r.status_code == 200, f"baseline PUT failed: {r.status_code}"

        conductor.crash_machine(2)

        start   = time.time()
        r       = primary_client.put("after-crash", "value")
        elapsed = time.time() - start

        assert elapsed < PUT_TIMEOUT, (
            f"PUT to primary hung for {elapsed:.2f}s — "
            f"replicate_to_all is retrying forever on the dead backup"
        )
        assert r.status_code == 200, (
            f"expected 200 from primary, got {r.status_code}"
        )

        full_view = conductor.get_view()
        new_view = {
            "defaultShard": [
                n for n in full_view["defaultShard"] if n["id"] != 0
            ]
        }
        fx.send_view(1, new_view)
        time.sleep(1)

        new_primary_client = fx.clients[1]

        r = new_primary_client.get("after-crash")
        assert r.status_code == 200, (
            f"surviving backup: expected 200, got {r.status_code}"
        )
        assert r.text == "value", (
            f"surviving backup: expected 'value', got '{r.text}'"
        )

        r = new_primary_client.get("baseline")
        assert r.status_code == 200 and r.text == "ok", (
            f"baseline broken after crash: status={r.status_code} body='{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"