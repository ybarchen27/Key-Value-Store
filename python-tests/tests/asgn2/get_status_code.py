from ...utils.kvs_multi_client import KVSMultiClient
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

def get_200_returns_value(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
 
        #checks if value is returned
        r = client.put("alice", "bob smells")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        r = client.get("alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
        assert r.text == "bob smells", (
            f"expected 'bob smells', got '{r.text}'"
        )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

def get_200_sets_cookie(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
 
        #checks if the cookie is set accordingly
        r = client.put("alice", "bob smells")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        r = client.get("alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
        assert "Set-Cookie" in r.headers, (
            f"expected Set-Cookie header in response, got {dict(r.headers)}"
        )
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

def get_404(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
 
        #tests if a missing key gets 404 error code
        r = client.get("alice")
        assert r.status_code == 404, (
            f"expected 404 for missing key, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body, got '{r.text}'"
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

def get_503_store_behind(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client_a = KVSMultiClient(conductor)
        client_b = KVSMultiClient(conductor)

        # write version 1 to node 0 before partition so node 1 gets it via sync
        r = client_a.put(0, "alice", "version 1")
        assert r.status_code == 200, (
            f"expected 200 for first put, got {r.status_code}"
        )

        # wait for sync — node 1 now has version 1
        fx.sleep_for_sync()

        # verify node 1 has version 1
        r = client_b.get(1, "alice")
        assert r.status_code == 200, (
            f"expected 200 from node 1 for version 1, got {r.status_code}"
        )
        assert r.text == "version 1", (
            f"expected 'version 1', got '{r.text}'"
        )

        # now partition node 0 so node 1 can't see future writes
        conductor.partition([0], "p0")

        conductor.describe_cluster()

        # write version 2 to node 0 only — node 1 is now behind
        r = client_a.put(0, "alice", "version 2")
        assert r.status_code == 200, (
            f"expected 200 for second put, got {r.status_code}"
        )

        # client b reads version 2 from node 0 — cookie now has vc for version 2
        r = client_b.get(0, "alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
        assert r.text == "version 2", (
            f"expected 'version 2', got '{r.text}'"
        )

        # client b asks node 1 — node 1 has version 1 but client b has seen version 2
        # returning version 1 would violate causality so node 1 must 503
        r = client_b.get(1, "alice", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 for causally stale get, got {r.status_code}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"

def get_503_store_empty(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        fx.broadcast_view(conductor.get_view())
 
        
        conductor.partition([0], "p0")
 
        conductor.describe_cluster()
 
        client_a = KVSMultiClient(conductor)
        client_b = KVSMultiClient(conductor)
 
        
        r = client_a.put(0, "alice", "bob smells")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )
 
        #client b reads alice from node 0
        r = client_b.get(0, "alice")
        assert r.status_code == 200, (
            f"expected 200 for get, got {r.status_code}"
        )
 
        #client b aks node 1 for "alice" returns nothing due to partition
        r = client_b.get(1, "alice", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 for causally stale get, got {r.status_code}"
        ) #node 1 returns 503 because the key exists it doesn't have it yet
 
        conductor.dump_all_container_logs(dir)
 
    return True, "ok"

def get_503_then_200_after_sync(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2, sync_time=1) as fx:
        fx.broadcast_view(conductor.get_view())

        log("\n> TEST 503 THEN 200 AFTER SYNC")

        # partition the nodes
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")

        conductor.describe_cluster()

        client_a = KVSMultiClient(conductor)
        client_b = KVSMultiClient(conductor)

        # client_a writes to node 0
        r = client_a.put(0, "mykey", "myvalue")
        assert r.status_code == 200, (
            f"expected 200 for put, got {r.status_code}"
        )

        # client_a reads from node 0 — gets cookie with causal context
        r = client_a.get(0, "mykey")
        assert r.status_code == 200, (
            f"expected 200 for get on node 0, got {r.status_code}"
        )

        # client_a asks node 1 — should 503 because node 1 doesn't have it yet
        r = client_a.get(1, "mykey", timeout=10)
        assert r.status_code == 503, (
            f"expected 503 from node 1 while partitioned, got {r.status_code}"
        )

        # heal the partition
        conductor.partition([0, 1], conductor.base_net_name)

        # wait for sync
        fx.sleep_for_sync()

        # now node 1 should have the key and return 200
        r = client_b.get(1, "mykey")
        assert r.status_code == 200, (
            f"expected 200 from node 1 after sync, got {r.status_code}"
        )
        assert r.text == "myvalue", (
            f"expected 'myvalue', got '{r.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"

