from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

# 7 Update then GET returns the newest value — the update test only checks PUT status codes, it never does a GET after to verify the updated value is returned!

def test_update_and_get(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        # put original value
        r = client.put("test-key", "original")
        assert r.status_code == 200

        # overwrite with new value
        r = client.put("test-key", "updated")
        assert r.status_code == 200

        # GET should return the newest value
        r = client.get("test-key")
        assert r.status_code == 200
        assert r.text == "updated", f"expected 'updated', got '{r.text}'"

        # make sure old value is gone
        assert r.text != "original", f"expected new value but got old value"

    return True, "ok"