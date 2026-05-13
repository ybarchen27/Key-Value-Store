from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

# 4) Key at maximum length (128 chars) — does a 128-char alphanumeric key work?

def test_max_length_key(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        key = "a" * 128  # 128 character key
        
        r = client.put(key, "somevalue")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = client.get(key)
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "somevalue", f"expected 'somevalue', got '{r.text}'"

    return True, "ok"