from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def concurrent_writes_converge(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST CONCURRENT WRITES CONVERGE")

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        client_a = KVSMultiClient(conductor)
        client_b = KVSMultiClient(conductor)

        r = client_a.put(0, "contested", "from-node-0")
        assert r.status_code == 200, (
            f"expected 200 for put on node 0, got {r.status_code}"
        )

        r = client_b.put(1, "contested", "from-node-1")
        assert r.status_code == 200, (
            f"expected 200 for put on node 1, got {r.status_code}"
        )

        conductor.partition([0, 1], conductor.base_net_name)

        # wait for sync
        fx.sleep_for_sync()


        r0 = client_a.get(0, "contested")
        r1 = client_b.get(1, "contested")

        assert r0.status_code == 200, (
            f"expected 200 from node 0, got {r0.status_code}"
        )
        assert r1.status_code == 200, (
            f"expected 200 from node 1, got {r1.status_code}"
        )
        assert r0.text == r1.text, (
            f"nodes disagree: node 0 has '{r0.text}', node 1 has '{r1.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
