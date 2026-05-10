from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger
 
 
def max_availability(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())
 
        log("\n> TEST MAX AVAILABILITY - CRISS CROSS DURING PARTITION")
 
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
 
        conductor.describe_cluster()
 
        client1 = KVSMultiClient(conductor)
        client2 = KVSMultiClient(conductor)
        client3 = KVSMultiClient(conductor)
        client4 = KVSMultiClient(conductor)
 
        r = client1.put(0, "x", "a")
        assert r.status_code == 200, (
            f"expected 200 for client1 put to node 0, got {r.status_code}"
        )
 
        r = client2.put(1, "x", "b")
        assert r.status_code == 200, (
            f"expected 200 for client2 put to node 1, got {r.status_code}"
        )
 
        r = client3.get(0, "x")
        assert r.status_code == 200, (
            f"expected 200 for client3 get from node 0, got {r.status_code}"
        )
        assert r.text == "a", f"expected 'a', got '{r.text}'"
 
        r = client4.get(1, "x")
        assert r.status_code == 200, (
            f"expected 200 for client4 get from node 1, got {r.status_code}"
        )
        assert r.text == "b", f"expected 'b', got '{r.text}'"
 
        r3 = client3.get(1, "x", timeout=10)
        r4 = client4.get(0, "x", timeout=10)
 
        statuses = {r3.status_code, r4.status_code}
        assert statuses == {200, 503}, (
            f"expected one 200 and one 503 for criss-cross reads, "
            f"got client3={r3.status_code}, client4={r4.status_code}"
        )
 
        if r3.status_code == 200:
            assert r3.text in ("a", "b"), f"expected 'a' or 'b', got '{r3.text}'"
        if r4.status_code == 200:
            assert r4.text in ("a", "b"), f"expected 'a' or 'b', got '{r4.text}'"
 
        conductor.partition([0, 1], conductor.base_net_name)
 
        fx.sleep_for_sync()
 
        fresh = KVSMultiClient(conductor)
        r0 = fresh.get(0, "x")
        r1 = fresh.get(1, "x")
 
        assert r0.status_code == 200, (
            f"expected 200 from node 0 after sync, got {r0.status_code}"
        )
        assert r1.status_code == 200, (
            f"expected 200 from node 1 after sync, got {r1.status_code}"
        )
        assert r0.text == r1.text, (
            f"nodes disagree after sync: node 0='{r0.text}', node 1='{r1.text}'"
        )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
 
