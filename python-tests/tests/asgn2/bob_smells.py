from provided_tests.utils.kvs_multi_client import KVSMultiClient

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def causal_bob_smells(conductor: ClusterConductor, dir, log: Logger):
<<<<<<< HEAD
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
=======
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
>>>>>>> 25f8bf96799122e7307efb8bdcebc99276694951
        fx.broadcast_view(conductor.get_view())
        alice = KVSMultiClient(conductor)
        bob = KVSMultiClient(conductor)
        carol = KVSMultiClient(conductor)

        log("\n> TEST CAUSAL BASIC 1")

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        # describe the new network topology
        log("\n> NETWORK TOPOLOGY")
        conductor.describe_cluster()

        # alice writes alice = bs to server node 0
        r = alice.put(0, "alice", "bob smells")
        assert r.status_code == 200, f"expected 200 for new key, got {r.status_code}"

        # bob reads alice from server node 0
        r = bob.get(0, "alice")
        assert r.status_code == 200, f"expected 200 for get, got {r.status_code}"
        assert r.text == "bob smells", f"wrong value returned: {r.json()}"

        # bob writes y = fua for server node 1
        r = bob.put(1, "bob", "f you alice")
        assert r.status_code == 200, f"expected ok for new key, got {r.status_code}"

        # carol reads y from server node 1
        r = carol.get(1, "bob")
        assert r.status_code == 200, f"expected ok for get, got {r.status_code}"
        assert r.text == "f you alice", f"wrong value returned: {r.json()}"

        log("Reading x from server 1 (should hang until timeout expires)")
        # carol reads x from server node 1 - should hang!
        r = carol.get(1, "alice", timeout=10)
        assert r.status_code == 503, (
            f"expected 408 (timeout) for get due to partition, got {r.status_code}"
        )

<<<<<<< HEAD
=======
        conductor.partition([0, 1], conductor.base_net_name)

        fx.sleep_for_sync()

        r = carol.get(1, "alice")
        assert r.status_code == 200
        assert r.text == "bob smells"

>>>>>>> 25f8bf96799122e7307efb8bdcebc99276694951
        # return score/reason
        return True, "ok"
