# by Ian Yam

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def causal_cons(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST CAUSAL: causal context should cause 503, not 404")

        # heal n0+n1 together, leave n2 alone
        conductor.partition([0, 1], "p01")
        conductor.partition([2], "p2")
        conductor.describe_cluster()

        client = KVSMultiClient(conductor)

        r = client.put(0, "x", "A")
        assert r.status_code == 200, f"expected 200 for put x on n0, got {r.status_code}"

        # let n0 and n1 sync
        fx.sleep_for_sync()

        # read x from n1 - client cookie now records seeing x
        r = client.get(1, "x")
        assert r.status_code == 200, f"expected 200 for get x on n1, got {r.status_code}"
        assert r.text == "A", f"expected 'A' for x on n1, got '{r.text}'"

        # write y=B on n1 - y now causally depends on x (read-before-write)
        r = client.put(1, "y", "B")
        assert r.status_code == 200, f"expected 200 for put y on n1, got {r.status_code}"

        # n2 is partitioned - has neither x nor y: should 503 on both gets
        r = client.get(2, "y", timeout=10)
        assert r.status_code == 503, f"expected 503 for y on n2, got {r.status_code}"

        r = client.get(2, "x", timeout=10)
        assert r.status_code == 503, f"expected 503 for x on n2, got {r.status_code}"

        # heal everything
        conductor.partition([0, 1, 2], conductor.base_net_name)
        fx.sleep_for_sync()

        # n2 should now serve both
        r = client.get(2, "x")
        assert r.status_code == 200, f"expected 200 for x on n2 after heal, got {r.status_code}"
        assert r.text == "A", f"expected 'A' for x on n2, got '{r.text}'"

        r = client.get(2, "y")
        assert r.status_code == 200, f"expected 200 for y on n2 after heal, got {r.status_code}"
        assert r.text == "B", f"expected 'B' for y on n2, got '{r.text}'"

        conductor.dump_all_container_logs(dir)
        return True, "ok"
