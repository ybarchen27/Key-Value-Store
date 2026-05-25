import time
import requests
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_get_put_after_isolating(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        r = primary_client.put("shared", "v1")
        assert r.status_code == 200, f"initial put failed: {r.status_code}"

        backup_url = fx.clients[1].base_url
        r = requests.get(f"{backup_url}/data/shared", allow_redirects=False, timeout=5)
        assert r.status_code == 307, (
            f"backup should redirect reads to primary, got {r.status_code}"
        )

        conductor.crash_machine(2)

        start = time.time()
        r = primary_client.put("shared", "v2", timeout=3.0)
        elapsed = time.time() - start
        assert r.status_code != 200 or elapsed >= 2.5, (
            f"primary acked a write ({r.status_code} in {elapsed:.2f}s) it could "
            f"not replicate to the still-in-view node 2"
        )

        new_view = {
            "defaultShard": [
                n for n in conductor.get_view()["defaultShard"] if n["id"] != 2
            ]
        }
        fx.send_view(0, new_view)
        fx.send_view(1, new_view)
        time.sleep(1)

        r = primary_client.put("shared", "final")
        assert r.status_code == 200, f"post-recovery put failed: {r.status_code}"
        r = primary_client.get("shared")
        assert r.status_code == 200 and r.text == "final", (
            f"post-recovery read wrong: status={r.status_code} body='{r.text}'"
        )

        r = requests.get(f"{fx.clients[1].base_url}/internal/keys", timeout=5)
        assert r.status_code == 200, f"backup internal/keys failed: {r.status_code}"
        assert r.json().get("shared") == "final", (
            f"backup missing latest value: {r.json().get('shared')}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"