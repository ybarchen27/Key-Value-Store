from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger
import random
 
 
def cc_stress_test_partitioned(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())
 
        log("\n> TEST CC STRESS TEST PARTITIONED")
 
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
 
        conductor.describe_cluster()
 
        num_clients = 10
        clients = [KVSMultiClient(conductor) for _ in range(num_clients)]
 
        written_on_node = {0: {}, 1: {}}
 
        log("\n> RUNNING 100 RANDOM PUTS TO NODE 0")
        ops = 0
        for i in range(100):
            client = clients[i % num_clients]
            key = f"key{i % 20}"
            value = f"val{i}"
            r = client.put(0, key, value)
            assert r.status_code == 200, (
                f"expected 200 for put {key}={value}, got {r.status_code}"
            )
            written_on_node[0][key] = value
            ops += 1
 
        log(f"\n> COMPLETED {ops} PUTS TO NODE 0")
 
        relay = KVSMultiClient(conductor)
        for key in list(written_on_node[0].keys())[:10]:
            r = relay.get(0, key)
            assert r.status_code == 200, (
                f"expected 200 for relay get {key}, got {r.status_code}"
            )
 
        r = relay.put(1, "relay-done", "yes")
        assert r.status_code == 200, (
            f"expected 200 for relay put, got {r.status_code}"
        )
        written_on_node[1]["relay-done"] = "yes"
 
        observer = KVSMultiClient(conductor)
        r = observer.get(1, "relay-done")
        assert r.status_code == 200, (
            f"expected 200 for observer get relay-done, got {r.status_code}"
        )
 
        log("\n> CHECKING 503 FOR ALL NODE 0 KEYS FROM NODE 1")
        for key in written_on_node[0]:
            r = observer.get(1, key, timeout=10)
            assert r.status_code == 503, (
                f"expected 503 for {key} from node 1 (partitioned), got {r.status_code}"
            )
 
        log("\n> HEALING PARTITION")
        conductor.partition([0, 1], conductor.base_net_name)
 
        fx.sleep_for_sync()
 
        log("\n> VERIFYING ALL KEYS ON BOTH NODES AFTER SYNC")
        fresh = KVSMultiClient(conductor)
 
        for key, value in written_on_node[0].items():
            r = fresh.get(1, key)
            assert r.status_code == 200, (
                f"expected 200 for {key} from node 1 after sync, got {r.status_code}"
            )
            assert r.text == value, (
                f"expected '{value}' for {key}, got '{r.text}'"
            )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"
 
