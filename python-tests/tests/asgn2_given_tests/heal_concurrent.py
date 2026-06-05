# described by Anthony Carmona isitanthony
# https://discord.com/channels/1488457106246996070/1494440825579634970/1498058646263693475
# Adapted by Claude

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def heal_concurrent(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        client0 = KVSMultiClient(conductor)
        client1 = KVSMultiClient(conductor)
        client2 = KVSMultiClient(conductor)

        log("\n> TEST HEAL: partition 3 nodes, concurrent writes, then heal")

        # partition each node into its own network
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
        conductor.partition([2], "p2")

        conductor.describe_cluster()

        # each node concurrently writes a different value to the same key
        r0 = client0.put(0, "x", "A")
        assert r0.status_code == 200, (
            f"expected 200 for put on node0, got {r0.status_code}"
        )

        r1 = client1.put(1, "x", "B")
        assert r1.status_code == 200, (
            f"expected 200 for put on node1, got {r1.status_code}"
        )

        r2 = client2.put(2, "x", "C")
        assert r2.status_code == 200, (
            f"expected 200 for put on node2, got {r2.status_code}"
        )

        # heal: put all nodes back on the same network
        conductor.partition([0, 1, 2], conductor.base_net_name)

        conductor.describe_cluster()

        # wait for sync
        fx.sleep_for_sync()

        # read from all nodes with fresh clients (no cookies)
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

        assert v0.text == v1.text, f"node0 ({v0.text}) != node1 ({v1.text})"
        assert v1.text == v2.text, f"node1 ({v1.text}) != node2 ({v2.text})"

        # the winning value should be one of A, B, or C
        assert v0.text in ("A", "B", "C"), f"unexpected value: {v0.text}"

        conductor.dump_all_container_logs(dir)
        return True, "ok"
