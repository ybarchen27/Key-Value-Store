from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_backup_put_redirect(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        backup_client = fx.clients[1]

        r = backup_client.put("redirect-key", "redirect-value", allow_redirects=False)
        assert r.status_code == 307, f"expected 307 from backup, got {r.status_code}"

        location = r.headers.get("Location")
        assert location is not None, "307 missing Location header"

        r2 = backup_client.put("redirect-key", "redirect-value")
        assert r2.status_code == 200, f"expected 200 after following redirect, got {r2.status_code}"

        r3 = fx.clients[0].get("redirect-key")
        assert r3.status_code == 200, f"expected 200, got {r3.status_code}"
        assert r3.text == "redirect-value", f"expected 'redirect-value', got '{r3.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"
