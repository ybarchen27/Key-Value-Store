import time
import requests
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_no_double_redirect(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]
        backup_url = fx.clients[1].base_url

        r = requests.put(
            f"{backup_url}/data/key1",
            data="value1",
            headers={"Content-Type": "text/plain"},
            allow_redirects=False,
            timeout=5,
        )
        assert r.status_code == 307, (
            f"expected backup to 307 a PUT, got {r.status_code}"
        )

        r = primary_client.put("key1", "value1")
        assert r.status_code == 200, (
            f"primary returned {r.status_code} — must not double-redirect"
        )

        r = requests.get(
            f"{backup_url}/data/key1",
            allow_redirects=False,
            timeout=5,
        )
        assert r.status_code == 307, (
            f"expected backup to 307 a GET, got {r.status_code}"
        )

        r = primary_client.get("key1")
        assert r.status_code == 200, (
            f"primary returned {r.status_code} on GET — must not double-redirect"
        )
        assert r.text == "value1", f"expected 'value1', got '{r.text}'"

        conductor.dump_all_container_logs(dir)

    return True, "ok"