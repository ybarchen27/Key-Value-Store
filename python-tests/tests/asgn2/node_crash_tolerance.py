from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def node_crash_tolerance(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        log("\n> TEST NODE CRASH TOLERANCE")

        # write a key to node 0 and sync
        r = client.put(0, "key1", "value1")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )

        fx.sleep_for_sync()


        r = client.get(1, "key1")
        assert r.status_code == 200, (
            f"expected 200 from node 1 after sync, got {r.status_code}"
        )

        # kill node 1
        log("\n> KILLING NODE 1")
        conductor.crash_machine(1)


        r = client.put(0, "key2", "value2")
        assert r.status_code == 200, (
            f"expected 200 for put after node 1 crash, got {r.status_code}"
        )

        r = client.get(0, "key1")
        assert r.status_code == 200, (
            f"expected 200 for get after node 1 crash, got {r.status_code}"
        )
        assert r.text == "value1", (
            f"expected 'value1', got '{r.text}'"
        )

        r = client.get(0, "key2")
        assert r.status_code == 200, (
            f"expected 200 for get of new key after crash, got {r.status_code}"
        )
        assert r.text == "value2", (
            f"expected 'value2', got '{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
