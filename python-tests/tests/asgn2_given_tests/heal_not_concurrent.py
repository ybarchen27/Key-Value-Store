# Written by Claude

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def heal_not_concurrent(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        log("\n> TEST HEAL NOT CONCURRENT: one node is causally ahead, must win")

        # write x=A to node0 before partition
        r = client.put(0, "x", "A")
        assert r.status_code == 200, f"expected 200 for put, got {r.status_code}"

        # let it sync to all nodes
        fx.sleep_for_sync()

        # partition all nodes
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
        conductor.partition([2], "p2")

        conductor.describe_cluster()

        # node0 writes again: clock becomes [2,0,0], which dominates the synced [1,0,0]
        r = client.put(0, "x", "B")
        assert r.status_code == 200, f"expected 200 for put, got {r.status_code}"

        # heal: put all nodes back on the same network
        conductor.partition([0, 1, 2], conductor.base_net_name)

        conductor.describe_cluster()

        # wait for sync
        fx.sleep_for_sync()

        # read from all nodes with fresh clients
        fresh0 = KVSMultiClient(conductor)
        fresh1 = KVSMultiClient(conductor)
        fresh2 = KVSMultiClient(conductor)

        v0 = fresh0.get(0, "x")
        v1 = fresh1.get(1, "x")
        v2 = fresh2.get(2, "x")

        assert v0.status_code == 200, (
            f"expected 200 for get on node0, got {v0.status_code}"
        )
        assert v1.status_code == 200, (
            f"expected 200 for get on node1, got {v1.status_code}"
        )
        assert v2.status_code == 200, (
            f"expected 200 for get on node2, got {v2.status_code}"
        )

        log(f"  node0: x={v0.text}")
        log(f"  node1: x={v1.text}")
        log(f"  node2: x={v2.text}")

        # node0's clock [2,0,0] dominates node1's and node2's [1,0,0]
        # so B must win — it's not a tiebreak, it's causally ahead
        assert v0.text == "B", f"expected 'B' on node0, got '{v0.text}'"
        assert v1.text == "B", f"expected 'B' on node1, got '{v1.text}'"
        assert v2.text == "B", f"expected 'B' on node2, got '{v2.text}'"

        conductor.dump_all_container_logs(dir)
        return True, "ok"
