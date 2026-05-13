from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

def ping_empty_body(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        r = client.ping()
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "", f"expected empty body, got '{r.text}'"

    return True, "ok"