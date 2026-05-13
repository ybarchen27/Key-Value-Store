from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_replication(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        primary_client = fx.clients[0]
        backup_client = fx.clients[2]

        r = primary_client.put("replicated-key", "replicated-value")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = backup_client.get("replicated-key")
        assert r.status_code in (200, 307), f"expected 200 or 307, got {r.status_code}"

        if r.status_code == 307:
            redirect_url = r.headers.get("Location")
            assert redirect_url is not None, "307 missing Location header"
            r = backup_client.get("replicated-key")
            assert r.status_code == 200, f"expected 200 after redirect, got {r.status_code}"

        assert r.text == "replicated-value", f"expected 'replicated-value', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"
