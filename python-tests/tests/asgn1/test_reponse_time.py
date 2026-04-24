from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

# 8 Response timing — spec says must reply within 5 seconds (hard to test but worth noting)

def test_response_time(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        # PUT must respond within 5 seconds
        r = client.put("test-key", "somevalue", timeout=5)
        assert r.status_code != 408, "PUT /data timed out after 5 seconds"
        assert r.status_code == 200

        # GET must respond within 5 seconds
        r = client.get("test-key", timeout=5)
        assert r.status_code != 408, "GET /data timed out after 5 seconds"
        assert r.status_code == 200

    return True, "ok"