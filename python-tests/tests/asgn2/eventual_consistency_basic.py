from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def eventual_consistency_basic(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        log("\n> TEST EVENTUAL CONSISTENCY BASIC")

        r = client.put(0, "foo", "bar")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )

        fx.sleep_for_sync()

        r = client.get(1, "foo")
        assert r.status_code == 200, (
            f"expected 200 from node 1 after sync, got {r.status_code}"
        )
        assert r.text == "bar", (
            f"expected 'bar' from node 1 after sync, got '{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
