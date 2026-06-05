# described by Namratha nam809_82968
# https://discord.com/channels/1488457106246996070/1494440825579634970/1498057348273672303
# Adapted by Claude

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def ghost(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        log("\n> TEST GHOST: unrelated key should return 404, not 503")

        # partition the two nodes
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        # write x=seen to node0
        r = client.put(0, "x", "seen")
        assert r.status_code == 200, f"expected 200 for put, got {r.status_code}"

        # client now has cookie {x: ...}, ask node1 for unrelated key "ghost"
        r = client.get(1, "ghost")
        assert r.status_code == 404, (
            f"expected 404 for unrelated key, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body, got '{r.text}'"

        conductor.dump_all_container_logs(dir)
        return True, "ok"
