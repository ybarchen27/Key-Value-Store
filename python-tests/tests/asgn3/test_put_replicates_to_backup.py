import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_put_replicates_to_backup(conductor: ClusterConductor, dir, log: Logger):
    """
    Verifies replication by writing to the primary, then crashing it and
    promoting a backup. If replication worked the new primary must serve
    the correct values immediately without a 404.
    """
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]
        backup_client  = fx.clients[1]

        r = primary_client.put("color", "red")
        assert r.status_code == 200, f"first PUT failed: {r.status_code}"

        r = primary_client.put("color", "blue")
        assert r.status_code == 200, f"second PUT failed: {r.status_code}"

        r = primary_client.put("animal", "bear")
        assert r.status_code == 200, f"third PUT failed: {r.status_code}"

        conductor.crash_machine(0)

        new_view = {
            "defaultShard": [conductor.get_node(1).get_view()]
        }
        fx.send_view(1, new_view)
        time.sleep(1)

        r = backup_client.get("color")
        assert r.status_code == 200, (
            f"new primary: expected 200 for 'color', got {r.status_code} — "
            f"replication may not have occurred"
        )
        assert r.text == "blue", (
            f"new primary: expected 'blue' (latest write), got '{r.text}' — "
            f"replication may be out of order"
        )

        r = backup_client.get("animal")
        assert r.status_code == 200, (
            f"new primary: expected 200 for 'animal', got {r.status_code}"
        )
        assert r.text == "bear", f"expected 'bear', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"