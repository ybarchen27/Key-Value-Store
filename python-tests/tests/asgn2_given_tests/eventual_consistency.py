# by Ian Yam

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger

def eventual_cons(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST EVENTUAL: writes on different nodes, no partitions")

        # puts in seperate clients so no causal context to lean on
        c0 = KVSMultiClient(conductor)
        c1 = KVSMultiClient(conductor)
        c2 = KVSMultiClient(conductor)

        r = c0.put(0, "x", "A")
        assert r.status_code == 200, f"expected 200 on n0 put, got {r.status_code}"

        r = c1.put(1, "y", "B")
        assert r.status_code == 200, f"expected 200 on n1 put, got {r.status_code}"

        r = c2.put(2, "z", "C")
        assert r.status_code == 200, f"expected 200 on n2 put, got {r.status_code}"

        # the eventually part
        fx.sleep_for_sync()

        # check all clients got the same kvs yayayaya
        for node in (0, 1, 2):
            fresh = KVSMultiClient(conductor)
            for key, expected in (("x", "A"), ("y", "B"), ("z", "C")):
                r = fresh.get(node, key)
                assert r.status_code == 200, (
                    f"expected 200 for {key} on n{node}, got {r.status_code}"
                )
                assert r.text == expected, (
                    f"expected '{expected}' for {key} on n{node}, got '{r.text}'"
                )

        conductor.dump_all_container_logs(dir)
        return True, "ok"