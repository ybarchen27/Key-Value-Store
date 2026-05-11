from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def kvs_grow(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=1) as fx:
        view_2 = {"defaultShard": conductor.get_view()["defaultShard"][:2]}
        fx.broadcast_view(view_2)

        client = KVSMultiClient(conductor)

        log("\n> TEST KVS GROW")

        keys_and_values = [
            ("apple", "red"),
            ("banana", "yellow"),
            ("cherry", "dark-red"),
            ("date", "brown"),
            ("elderberry", "purple"),
        ]

        for key, value in keys_and_values:
            r = client.put(0, key, value)
            assert r.status_code == 200, (
                f"expected 200 for put {key}, got {r.status_code}"
            )

        fx.sleep_for_sync()

        for key, value in keys_and_values:
            r = client.get(1, key)
            assert r.status_code == 200, (
                f"expected 200 from node 1 for {key}, got {r.status_code}"
            )
            assert r.text == value, (
                f"expected '{value}' from node 1 for {key}, got '{r.text}'"
            )

        log("\n> ADDING NODE 2 TO CLUSTER")
        fx.broadcast_view(conductor.get_view())

        fx.sleep_for_sync()

        fresh_client = KVSMultiClient(conductor)

        for key, value in keys_and_values:
            r = fresh_client.get(2, key)
            assert r.status_code == 200, (
                f"expected 200 from new node 2 for {key}, got {r.status_code}"
            )
            assert r.text == value, (
                f"expected '{value}' from node 2 for {key}, got '{r.text}'"
            )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
