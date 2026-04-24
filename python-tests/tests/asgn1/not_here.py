from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

# 1) GET a key that doesn't exist → should return 404 with empty body (your code handles it but it's never tested)
# 2) The response body for 404 must be empty — spec says "body MUST be empty"

def not_here(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:

        client = fx.clients[0]

        r = client.get("test1")
        assert r.status_code == 404, (
            f"expected get status code to be 404, got {r.status_code}"
        )

        assert r.text == "", f"expected empty body, got '{r.text}'"

        conductor.dump_all_container_logs(dir)

        return True, "ok"