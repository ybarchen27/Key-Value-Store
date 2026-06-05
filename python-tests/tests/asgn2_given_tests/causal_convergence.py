# by Ian Yam
# based on Zephris's test for convergence in voice channel 'one group at a time' chat

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def causal_convergence(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=3) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST CAUSAL CONVERGENCE: concurrent writes, total-order check on cross-replica reads")

        # partition s1 and s2 from each other
        conductor.partition([0], "s1")
        conductor.partition([1], "s2")
        conductor.describe_cluster()

        c1 = KVSMultiClient(conductor)
        c2 = KVSMultiClient(conductor)
        c3 = KVSMultiClient(conductor)
        c4 = KVSMultiClient(conductor)

        # c1.put(s1, x, "c1")
        r = c1.put(0, "x", "c1")
        assert r.status_code == 200, f"expected 200 for c1 put, got {r.status_code}"

        # c2.put(s2, x, "c2")
        r = c2.put(1, "x", "c2")
        assert r.status_code == 200, f"expected 200 for c2 put, got {r.status_code}"

        # c3.get(s1) => "c1"
        r = c3.get(0, "x")
        assert r.status_code == 200, f"expected 200 for c3.get(s1), got {r.status_code}"
        assert r.text == "c1", f"expected 'c1', got '{r.text}'"

        # c4.get(s2) => "c2"
        r = c4.get(1, "x")
        assert r.status_code == 200, f"expected 200 for c4.get(s2), got {r.status_code}"
        assert r.text == "c2", f"expected 'c2', got '{r.text}'"

        # either scenario a
        # c3.get(s2) => "c2"
        # c4.get(s1) => 503
        # or scenario b:
        # c3.get(s2) => 503
        # c4.get(s1) => "c1"
        r3 = c3.get(1, "x", timeout=10)
        r4 = c4.get(0, "x", timeout=10)

        log(f"  c3.get(s2) -> {r3.status_code} '{r3.text}'")
        log(f"  c4.get(s1) -> {r4.status_code} '{r4.text}'")

        # one of two scenarios depending on tiebreak direction
        scenario_a = r3.status_code == 200 and r3.text == "c2" and r4.status_code == 503
        scenario_b = r3.status_code == 503 and r4.status_code == 200 and r4.text == "c1"

        assert scenario_a or scenario_b, (
            f"expected one of:\n"
            f"  c3.get(s2)=200 'c2' AND c4.get(s1)=503\n"
            f"  c3.get(s2)=503 AND c4.get(s1)=200 'c1'\n"
            f"got c3.get(s2)={r3.status_code} '{r3.text}', c4.get(s1)={r4.status_code} '{r4.text}'"
        )

        conductor.dump_all_container_logs(dir)
        return True, "ok"
