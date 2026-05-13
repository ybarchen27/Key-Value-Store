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
 
        rng = random.Random(138)
        written_on_node = {0: {}, 1: {}}
 
        log("\n> RUNNING 100 RANDOM PUTS/GETS TO NODE 0")
        put_ops = 0
        get_ops = 0
        for i in range(100):
            client = clients[rng.randrange(num_clients)]
            should_put = not written_on_node[0] or rng.random() < 0.65
            if should_put:
                key = f"key{rng.randrange(20)}"
                value = f"val{i}"
                r = client.put(0, key, value)
                assert r.status_code == 200, (
                    f"expected 200 for put {key}={value}, got {r.status_code}"
                )
                written_on_node[0][key] = value
                put_ops += 1
            else:
                key = rng.choice(list(written_on_node[0].keys()))
                r = client.get(0, key)
                assert r.status_code == 200, (
                    f"expected 200 for random get {key}, got {r.status_code}"
                )
                assert r.text == written_on_node[0][key], (
                    f"expected '{written_on_node[0][key]}' for {key}, got '{r.text}'"
                )
                get_ops += 1
 
        log(f"\n> COMPLETED {put_ops} PUTS AND {get_ops} GETS TO NODE 0")
 
        relay = KVSMultiClient(conductor)
        for key in written_on_node[0]:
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
 
