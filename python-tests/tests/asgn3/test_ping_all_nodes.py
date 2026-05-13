import requests
import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_ping_all_nodes(conductor: ClusterConductor, dir, log: Logger):
    """
    Spec: GET /ping MUST return 200 with an empty body within a timely
    manner on every node.
    """
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        for i in range(3):
            endpoint = conductor.node_external_endpoint(i)
            url = f"{endpoint}/ping"

            start = time.time()
            r = requests.get(url, timeout=2)
            elapsed = time.time() - start

            assert r.status_code == 200, f"node {i}: expected 200, got {r.status_code}"
            assert r.content == b"", f"node {i}: expected empty body, got {r.content!r}"
            assert elapsed < 1.0, f"node {i}: /ping took {elapsed:.2f}s"

        conductor.dump_all_container_logs(dir)

    return True, "ok"