import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_sequential_writes_return_latest(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        writes = ["v1", "v2", "v3", "v4", "v5"]
        for value in writes:
            r = primary_client.put("counter", value)
            assert r.status_code == 200, f"PUT '{value}' failed: {r.status_code}"

            r = primary_client.get("counter")
            assert r.status_code == 200, f"GET after PUT '{value}' failed: {r.status_code}"
            assert r.text == value, (
                f"after acknowledging PUT '{value}', GET returned '{r.text}'"
            )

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

        r = new_primary_client.get("counter")
        assert r.status_code == 200, (
            f"new primary: expected 200, got {r.status_code}"
        )
        assert r.text == "v5", (
            f"new primary: expected 'v5', got '{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
