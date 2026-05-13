from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

# 3) PUT /view returns 200 — never explicitly tested

def test_view(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        # send a valid view
        view = conductor.get_view()
        r = client.send_view(view)
        
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "", f"expected empty body, got '{r.text}'"

    return True, "ok"