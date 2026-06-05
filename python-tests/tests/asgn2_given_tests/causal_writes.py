# by Ian Yam
# based on Zephris's test for writing before write in voice channel 'one group at a time' chat

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def causal_writes(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST CAUSAL WRITES: same client writes x on s2 then s1 across partition")

        conductor.partition([0], "s1")
        conductor.partition([1], "s2")
        conductor.describe_cluster()

        c1 = KVSMultiClient(conductor)
        c3 = KVSMultiClient(conductor)
        c4 = KVSMultiClient(conductor)


        r = c1.put(1, "x", "c2")
        assert r.status_code == 200, f"expected 200 for c1.put(s2), got {r.status_code}"

        r = c1.put(0, "x", "c1")
        assert r.status_code == 200, f"expected 200 for c1.put(s1), got {r.status_code}"

        r = c3.get(0, "x")
        assert r.status_code == 200, f"expected 200 for c3.get(s1), got {r.status_code}"
        assert r.text == "c1", f"expected 'c1', got '{r.text}'"

        r = c4.get(1, "x")
        assert r.status_code == 200, f"expected 200 for c4.get(s2), got {r.status_code}"
        assert r.text == "c2", f"expected 'c2', got '{r.text}'"

        r = c3.get(1, "x", timeout=10)
        assert r.status_code == 503, f"expected 503 for c3.get(s2), got {r.status_code}"

        r = c4.get(0, "x", timeout=10)
        assert r.status_code == 200, f"expected 200 for c4.get(s1), got {r.status_code}"
        assert r.text == "c1", f"expected 'c1', got '{r.text}'"

        conductor.dump_all_container_logs(dir)
        return True, "ok"
