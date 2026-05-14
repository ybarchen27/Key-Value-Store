import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_new_node_gets_state(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        keys_and_values = {
            "fruit":  "apple",
            "animal": "bear",
            "color":  "cyan",
        }
        for k, v in keys_and_values.items():
            r = primary_client.put(k, v)
            assert r.status_code == 200, f"PUT '{k}' failed: {r.status_code}"

        conductor.crash_machine(0)

        full_view = conductor.get_view()
        new_view = {
            "defaultShard": [
                n for n in full_view["defaultShard"] if n["id"] != 0
            ]
        }
        fx.send_view(1, new_view)
        fx.send_view(2, new_view)
        time.sleep(1)

        new_primary_client = fx.clients[1]

        for k, expected in keys_and_values.items():
            r = new_primary_client.get(k)
            assert r.status_code == 200, (
                f"new primary: expected 200 for '{k}', got {r.status_code} — "
                f"replication may not have occurred before crash"
            )
            assert r.text == expected, (
                f"new primary: expected '{expected}' for '{k}', got '{r.text}'"
            )

        r = new_primary_client.put("post-failover", "yes")
        assert r.status_code == 200, f"post-failover PUT failed: {r.status_code}"

        r = new_primary_client.get("post-failover")
        assert r.status_code == 200, f"post-failover GET failed: {r.status_code}"
        assert r.text == "yes", f"expected 'yes', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"