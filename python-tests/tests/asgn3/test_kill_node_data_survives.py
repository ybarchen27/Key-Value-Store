import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_kill_node_data_survives(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        for i in range(5):
            r = primary_client.put(f"key{i}", f"val{i}")
            assert r.status_code == 200, f"put key{i} failed: {r.status_code}"

        conductor.crash_machine(2)

        new_view = {
            "defaultShard": [
                n for n in conductor.get_view()["defaultShard"] if n["id"] != 2
            ]
        }
        fx.send_view(0, new_view)
        fx.send_view(1, new_view)
        time.sleep(1)

        for i in range(5):
            r = primary_client.get(f"key{i}")
            assert r.status_code == 200, f"key{i} lost after kill: {r.status_code}"
            assert r.text == f"val{i}", f"key{i} wrong value: '{r.text}'"

        r = primary_client.put("after-kill", "fresh")
        assert r.status_code == 200, f"post-kill put failed: {r.status_code}"
        r = primary_client.get("after-kill")
        assert r.status_code == 200 and r.text == "fresh", (
            f"post-kill read wrong: status={r.status_code} body='{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
