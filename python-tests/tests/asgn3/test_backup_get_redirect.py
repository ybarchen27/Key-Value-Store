from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_backup_get_redirect(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        primary_client = fx.clients[0]
        backup_client = fx.clients[1]

        r = primary_client.put("get-redirect-key", "get-redirect-value")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        r = backup_client.get("get-redirect-key", allow_redirects=False)
        assert r.status_code == 307, f"expected 307 from backup GET, got {r.status_code}"

        location = r.headers.get("Location")
        assert location is not None, "307 missing Location header"

        r2 = backup_client.get("get-redirect-key")
        assert r2.status_code == 200, f"expected 200 after redirect, got {r2.status_code}"
        assert r2.text == "get-redirect-value", f"expected 'get-redirect-value', got '{r2.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"
