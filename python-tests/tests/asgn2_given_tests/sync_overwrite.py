# Based on a lamport diagram I (Advaith) drew

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def sync_overwrite(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        c1 = KVSMultiClient(conductor)
        c2 = KVSMultiClient(conductor)

        log("\n> TEST SYNC OVERWRITE: server should get new value in sync")

        conductor.describe_cluster()

        # c1 writes x=b to node0
        r = c1.put(0, "x", "b")
        assert r.status_code == 200, f"expected 200 for put, got {r.status_code}"

        fx.sleep_for_sync()
        
        # c2 gets x from node1, should be b
        r = c2.get(1, "x")
        assert r.status_code == 200, f"expected 200 for get, got {r.status_code}"
        assert r.text == "b", f"expected 'b' for x, got '{r.text}'"

        fx.sleep_for_sync()

        # c1 now updates x=a on node0, which should overwrite the synced b
        r = c1.put(0, "x", "a")
        assert r.status_code == 200, f"expected 200 for put, got {r.status_code}"

        fx.sleep_for_sync()

        # c2 gets x from node1 again, should be a
        r = c2.get(1, "x")
        assert r.status_code == 200, f"expected 200 for get, got {r.status_code}"
        assert r.text == "a", f"expected 'a' for x, got '{r.text}'"

        conductor.dump_all_container_logs(dir)
        return True, "ok"
