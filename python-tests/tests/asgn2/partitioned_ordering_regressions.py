from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.util import Logger


def same_replica_divergent_history_latest_wins(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST SAME REPLICA DIVERGENT HISTORY: latest local PUT wins")

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        contextual = KVSMultiClient(conductor)
        fresh = KVSMultiClient(conductor)

        r = contextual.put(1, "remote-history", "seen-on-node-1")
        assert r.status_code == 200, (
            f"expected 200 while creating remote history, got {r.status_code}"
        )

        r = contextual.put(0, "target", "first")
        assert r.status_code == 200, (
            f"expected 200 for first target PUT, got {r.status_code}"
        )

        r = fresh.put(0, "target", "second")
        assert r.status_code == 200, (
            f"expected 200 for second target PUT, got {r.status_code}"
        )

        r = fresh.get(0, "target")
        assert r.status_code == 200, (
            f"expected 200 after second acknowledged PUT, got {r.status_code}"
        )
        assert r.text == "second", (
            "a replica must order concurrent writes it processes by acknowledgement "
            f"order; expected 'second', got '{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"


def two_sided_partitioned_causal_stress(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST TWO-SIDED PARTITIONED CAUSAL STRESS")

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        history_for_node_0 = KVSMultiClient(conductor)
        history_for_node_1 = KVSMultiClient(conductor)

        r = history_for_node_0.put(1, "seed-from-1", "seed-1")
        assert r.status_code == 200
        r = history_for_node_1.put(0, "seed-from-0", "seed-0")
        assert r.status_code == 200

        expected = {0: {}, 1: {}}

        for i in range(20):
            key_0 = f"left-{i}"
            key_1 = f"right-{i}"

            r = history_for_node_0.put(0, key_0, f"contextual-left-{i}")
            assert r.status_code == 200, (
                f"expected 200 for contextual PUT {key_0}, got {r.status_code}"
            )
            fresh_0 = KVSMultiClient(conductor)
            expected_0 = f"latest-left-{i}"
            r = fresh_0.put(0, key_0, expected_0)
            assert r.status_code == 200, (
                f"expected 200 for latest PUT {key_0}, got {r.status_code}"
            )
            r = fresh_0.get(0, key_0)
            assert r.status_code == 200 and r.text == expected_0, (
                f"expected latest acknowledged value '{expected_0}' for {key_0}, "
                f"got status={r.status_code} body='{r.text}'"
            )
            expected[0][key_0] = expected_0

            r = history_for_node_1.put(1, key_1, f"contextual-right-{i}")
            assert r.status_code == 200, (
                f"expected 200 for contextual PUT {key_1}, got {r.status_code}"
            )
            fresh_1 = KVSMultiClient(conductor)
            expected_1 = f"latest-right-{i}"
            r = fresh_1.put(1, key_1, expected_1)
            assert r.status_code == 200, (
                f"expected 200 for latest PUT {key_1}, got {r.status_code}"
            )
            r = fresh_1.get(1, key_1)
            assert r.status_code == 200 and r.text == expected_1, (
                f"expected latest acknowledged value '{expected_1}' for {key_1}, "
                f"got status={r.status_code} body='{r.text}'"
            )
            expected[1][key_1] = expected_1

        relay_0_to_1 = KVSMultiClient(conductor)
        for key, value in expected[0].items():
            r = relay_0_to_1.get(0, key)
            assert r.status_code == 200 and r.text == value
        r = relay_0_to_1.put(1, "left-relay", "complete")
        assert r.status_code == 200

        observer_1 = KVSMultiClient(conductor)
        r = observer_1.get(1, "left-relay")
        assert r.status_code == 200
        for key in expected[0]:
            r = observer_1.get(1, key, timeout=10)
            assert r.status_code == 503, (
                f"expected 503 for missing causal dependency {key} on node 1, "
                f"got {r.status_code}"
            )

        relay_1_to_0 = KVSMultiClient(conductor)
        for key, value in expected[1].items():
            r = relay_1_to_0.get(1, key)
            assert r.status_code == 200 and r.text == value
        r = relay_1_to_0.put(0, "right-relay", "complete")
        assert r.status_code == 200

        observer_0 = KVSMultiClient(conductor)
        r = observer_0.get(0, "right-relay")
        assert r.status_code == 200
        for key in expected[1]:
            r = observer_0.get(0, key, timeout=10)
            assert r.status_code == 503, (
                f"expected 503 for missing causal dependency {key} on node 0, "
                f"got {r.status_code}"
            )

        conductor.partition([0, 1], conductor.base_net_name)
        fx.sleep_for_sync()

        for node_id in (0, 1):
            fresh = KVSMultiClient(conductor)
            for source in (0, 1):
                for key, value in expected[source].items():
                    r = fresh.get(node_id, key)
                    assert r.status_code == 200, (
                        f"expected 200 for {key} on node {node_id} after healing, "
                        f"got {r.status_code}"
                    )
                    assert r.text == value, (
                        f"expected '{value}' for {key} on node {node_id}, "
                        f"got '{r.text}'"
                    )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
