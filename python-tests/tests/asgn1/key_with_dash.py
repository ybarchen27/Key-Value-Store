from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

#Keys with dashes — the spec allows - in keys, e.g. my-key

def key_with_dash(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        key = "my-key-123"
        
        r = client.put(key, "somevalue")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = client.get(key)
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "somevalue", f"expected 'somevalue', got '{r.text}'"

    return True, "ok"