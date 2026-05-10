from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def cc_stress_test_partitioned(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST CC STRESS TEST PARTITIONED")

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        num_clients = 5
        clients = [KVSMultiClient(conductor) for _ in range(num_clients)]

        log("\n> WRITING CAUSAL CHAINS TO NODE 0")
        for i, client in enumerate(clients):
            for j in range(3):
                key = f"c{i}-k{j}"
                value = f"v{i}-{j}"
                r = client.put(0, key, value)
                assert r.status_code == 200, (
                    f"expected 200 for put {key}, got {r.status_code}"
                )

        log("\n> RELAY CLIENT READS FROM NODE 0, WRITES TO NODE 1")
        relay = KVSMultiClient(conductor)

        for i in range(num_clients):
            key = f"c{i}-k2"
            r = relay.get(0, key)
            assert r.status_code == 200, (
                f"expected 200 for relay get {key}, got {r.status_code}"
            )

        r = relay.put(1, "summary", "done")
        assert r.status_code == 200, (
            f"expected 200 for relay put summary, got {r.status_code}"
        )

        observer = KVSMultiClient(conductor)
        r = observer.get(1, "summary")
        assert r.status_code == 200, (
            f"expected 200 for observer get summary, got {r.status_code}"
        )

        log("\n> CHECKING 503 FOR ALL CHAIN KEYS FROM NODE 1")
        for i in range(num_clients):
            for j in range(3):
                key = f"c{i}-k{j}"
                r = observer.get(1, key, timeout=10)
                assert r.status_code == 503, (
                    f"expected 503 for {key} from node 1 (partitioned), got {r.status_code}"
                )

        log("\n> HEALING PARTITION")
        conductor.partition([0, 1], conductor.base_net_name)

        fx.sleep_for_sync()

        log("\n> VERIFYING ALL KEYS ON NODE 1 AFTER SYNC")
        fresh = KVSMultiClient(conductor)
        for i in range(num_clients):
            for j in range(3):
                key = f"c{i}-k{j}"
                value = f"v{i}-{j}"
                r = fresh.get(1, key)
                assert r.status_code == 200, (
                    f"expected 200 for {key} from node 1 after sync, got {r.status_code}"
                )
                assert r.text == value, (
                    f"expected '{value}' for {key}, got '{r.text}'"
                )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
