import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_sequential_write_rejection(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        r = primary_client.put("k0", "v0")
        assert r.status_code == 200, f"baseline put failed: {r.status_code}"

        conductor.partition_nodes([0, 1], [2])
        time.sleep(1)

        start = time.time()
        r = primary_client.put("k1", "v1", timeout=3.0)
        elapsed = time.time() - start
        assert r.status_code != 200 or elapsed >= 2.5, (
            f"primary acked write ({r.status_code} in {elapsed:.2f}s) while node 2 "
            f"is partitioned but still in the view; violates strong consistency"
        )

        new_view = {
            "defaultShard": [
                n for n in conductor.get_view()["defaultShard"] if n["id"] != 2
            ]
        }
        fx.send_view(0, new_view)
        fx.send_view(1, new_view)
        time.sleep(1)

        r = primary_client.put("k1", "v1")
        assert r.status_code == 200, f"put after view change failed: {r.status_code}"

        for val in ["a", "b", "c"]:
            r = primary_client.put("seq", val)
            assert r.status_code == 200, f"seq put '{val}' failed: {r.status_code}"
        r = primary_client.get("seq")
        assert r.status_code == 200 and r.text == "c", (
            f"latest write not returned: status={r.status_code} body='{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
