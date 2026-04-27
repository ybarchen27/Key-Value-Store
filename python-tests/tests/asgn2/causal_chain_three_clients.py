from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def causal_chain_three_clients(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST CAUSAL CHAIN THREE CLIENTS")

        # partition nodes so they can't sync
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        alice = KVSMultiClient(conductor)
        bob = KVSMultiClient(conductor)
        carol = KVSMultiClient(conductor)

        # alice writes x=1 to node 0
        r = alice.put(0, "x", "1")
        assert r.status_code == 200, (
            f"expected 200 for alice put, got {r.status_code}"
        )

        # bob reads x from node 0 — bob's cookie now carries x's causal context
        r = bob.get(0, "x")
        assert r.status_code == 200, (
            f"expected 200 for bob get x, got {r.status_code}"
        )
        assert r.text == "1", (
            f"expected '1', got '{r.text}'"
        )

        # bob writes y=2 to node 1 carrying his cookie
        # node 1 now knows x=1 happened before y=2
        r = bob.put(1, "y", "2")
        assert r.status_code == 200, (
            f"expected 200 for bob put y, got {r.status_code}"
        )

        # carol reads y from node 1 — carol's cookie now carries both x and y context
        r = carol.get(1, "y")
        assert r.status_code == 200, (
            f"expected 200 for carol get y, got {r.status_code}"
        )
        assert r.text == "2", (
            f"expected '2', got '{r.text}'"
        )

        # carol asks node 1 for x — must 503 because node 1 doesn't have x
        # but carol's context implies x happened before something she's seen
        r = carol.get(1, "x", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 for carol get x from node 1, got {r.status_code}"
        )

        # heal partition
        conductor.partition([0, 1], conductor.base_net_name)

        fx.sleep_for_sync()

        # after sync carol should get x=1 from node 1
        r = carol.get(1, "x")
        assert r.status_code == 200, (
            f"expected 200 for carol get x after sync, got {r.status_code}"
        )
        assert r.text == "1", (
            f"expected '1', got '{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
