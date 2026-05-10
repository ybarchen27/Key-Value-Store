from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def max_availability(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST MAX AVAILABILITY - CRISS CROSS")

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        client1 = KVSMultiClient(conductor)
        client2 = KVSMultiClient(conductor)

        r = client1.put(0, "x", "a")
        assert r.status_code == 200, (
            f"expected 200 for client1 put to node 0, got {r.status_code}"
        )

        r = client2.put(1, "x", "b")
        assert r.status_code == 200, (
            f"expected 200 for client2 put to node 1, got {r.status_code}"
        )

        conductor.partition([0, 1], conductor.base_net_name)

        fx.sleep_for_sync()

        r1 = client1.get(1, "x")
        r2 = client2.get(0, "x")

        assert r1.status_code == 200, (
            f"expected 200 for client1 get from node 1, got {r1.status_code}"
        )
        assert r2.status_code == 200, (
            f"expected 200 for client2 get from node 0, got {r2.status_code}"
        )
        assert r1.text == r2.text, (
            f"nodes disagree after sync: node 1 has '{r1.text}', node 0 has '{r2.text}'"
        )
        assert r1.text in ("a", "b"), (
            f"expected 'a' or 'b', got '{r1.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
